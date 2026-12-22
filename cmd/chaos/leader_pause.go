package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"syscall"
	"time"
)

// electionTimeout bounds how long the harness waits, with the leader stopped,
// for another node to win an election. hashicorp/raft defaults elect a new
// leader within a few seconds.
const electionTimeout = 60 * time.Second

const (
	becameLeader   = "coordinator: became leader"
	lostLeadership = "coordinator: lost leadership"
)

// leaderPause records what the leader-pause scenario did, for the report.
type leaderPause struct {
	oldLeader  *proc
	pauseLine  int // number of lines in the old leader's log at SIGSTOP
	wakeLine   int // the same at SIGCONT; it cannot have written any in between
	trigger    string
	newLeader  *proc
	elected    string // the new leader's "became leader" line
	pausedAt   time.Duration
	electedAt  time.Duration
	resumedAt  time.Duration
	workerLine map[*proc]int // number of lines in each worker log at SIGSTOP
}

// currentLeader's two ways of not finding exactly one leader. With none, an
// election is under way and waiting may help. With two, a deposed leader has
// not logged stepping down yet.
var (
	errNoLeader   = errors.New("no running coordinator's log says it leads")
	errTwoLeaders = errors.New("more than one running coordinator's log says it leads")
)

// currentLeader returns the one coordinator whose latest leadership line is
// "became leader", or errNoLeader or errTwoLeaders.
//
// It considers only running, unstopped coordinators, and only what each has
// logged since it started. A SIGKILLed leader never logs losing leadership, so
// by its log alone it would lead forever, even after a restart.
func (h *harness) currentLeader() (*proc, error) {
	var leaders []*proc
	for _, c := range h.liveCoords() {
		became, lost := 0, 0
		for i, l := range linesFrom(c.log, c.logStart) {
			switch {
			case strings.Contains(l, becameLeader):
				became = i + 1
			case strings.Contains(l, lostLeadership):
				lost = i + 1
			}
		}
		if became > lost {
			leaders = append(leaders, c)
		}
	}
	switch len(leaders) {
	case 0:
		return nil, errNoLeader
	case 1:
		return leaders[0], nil
	default:
		var names []string
		for _, l := range leaders {
			names = append(names, l.node)
		}
		return nil, fmt.Errorf("%w: %s", errTwoLeaders, strings.Join(names, ", "))
	}
}

func countLines(path, sub string) int {
	n := 0
	for _, l := range readLines(path) {
		if strings.Contains(l, sub) {
			n++
		}
	}
	return n
}

// runLeaderPause stops the leader as soon as jobs are in flight, waits for
// another node to win the election, then resumes the old leader, at once or
// after --leader-hold. Every exit path leaves the leader resumed: here on
// success, through cleanup otherwise.
//
// Resumed at once, the old leader finds its lease expired and steps down. Held
// past the heartbeat timeout, it also finds every job it knew of stale, so its
// watchdog may try to requeue them before it learns that it no longer leads.
func (h *harness) runLeaderPause(ctx context.Context) error {
	lp := &leaderPause{workerLine: map[*proc]int{}}
	h.lp = lp

	leader, err := h.currentLeader()
	if err != nil {
		return fmt.Errorf("leader-pause: %w", err)
	}
	lp.oldLeader = leader

	// 1. Wait until some worker is executing a job, so the election happens
	//    with jobs in flight.
	ok, err := waitFor(ctx, h.opt.poll, 30*time.Second, func() bool {
		for _, w := range h.cl.workers {
			if _, l := findLine(w.log, "worker: executing job id="); l != "" {
				lp.trigger = h.workerLabel(w) + ": " + l
				return true
			}
		}
		return false
	})
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("leader-pause: no worker started a job within 30s")
	}

	// Snapshot "became leader" counts on the other nodes, so only a new
	// election counts, not the one at startup.
	before := map[*proc]int{}
	for _, c := range h.cl.coords {
		if c != leader {
			before[c] = countLines(c.log, becameLeader)
		}
	}
	lp.pauseLine = len(readLines(leader.log))
	for _, w := range h.cl.workers {
		lp.workerLine[w] = len(readLines(w.log))
	}

	// 2. Stop the leader.
	h.startOutage("leader " + leader.node + " paused")
	if err := h.sig.send(leader, syscall.SIGSTOP); err != nil {
		return err
	}
	lp.pausedAt = time.Since(h.start)
	h.logf("leader-pause: stopped leader %s (jobs in flight: %s)", leader.node, lp.trigger)

	// 3. Wait for another node to log "became leader".
	ok, err = waitFor(ctx, h.opt.poll, electionTimeout, func() bool {
		for c, n := range before {
			if countLines(c.log, becameLeader) > n {
				lp.newLeader = c
				lines := linesWith(c.log, becameLeader)
				lp.elected = strings.TrimSpace(lines[len(lines)-1])
				return true
			}
		}
		return false
	})
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("leader-pause: no other node became leader within %s", electionTimeout)
	}
	lp.electedAt = time.Since(h.start)
	h.logf("leader-pause: %s became leader %.1fs after the pause", lp.newLeader.node, (lp.electedAt - lp.pausedAt).Seconds())

	// 4. Resume the old leader. It wakes up still believing it leads.
	if h.opt.leaderHold > 0 {
		h.logf("leader-pause: holding %s stopped for another %s", leader.node, h.opt.leaderHold)
		until := h.start.Add(lp.electedAt + h.opt.leaderHold)
		if _, err := waitFor(ctx, h.opt.poll, time.Until(until), func() bool { return false }); err != nil {
			return err
		}
	}
	lp.wakeLine = len(readLines(leader.log))
	if err := h.sig.send(leader, syscall.SIGCONT); err != nil {
		return err
	}
	lp.resumedAt = time.Since(h.start)
	h.logf("leader-pause: resumed old leader %s after %.1fs stopped", leader.node, (lp.resumedAt - lp.pausedAt).Seconds())
	return nil
}

// waking is what the old leader did once it was resumed, by its own log and up
// to its next election as leader, if there was one.
type waking struct {
	stepDown string   // why it stepped down
	watchdog string   // its watchdog's refused proposal, or ""
	cleared  []string // entries of its own that the new leader made it discard
	acted    []string // requeues and failures it carried out, which must not happen
	again    string   // its line on becoming leader again, or ""
}

func (lp *leaderPause) waking() waking {
	const unknown = "not logged"
	w := waking{stepDown: unknown}
	lease, vote, reply, stepped := false, false, false, false
	for i, l := range linesFrom(lp.oldLeader.log, lp.wakeLine) {
		if strings.Contains(l, becameLeader) {
			w.again = l
			break // from here on it may requeue like any leader
		}
		numbered := fmt.Sprintf("%4d: %s", lp.wakeLine+i+1, l)
		switch {
		case strings.Contains(l, "failed to contact quorum of nodes, stepping down"):
			lease = true
		case strings.Contains(l, "lost leadership because received a requestVote with a newer term"):
			vote = true
		case strings.Contains(l, "peer has newer term, stopping replication"):
			reply = true
		case strings.Contains(l, "raft: entering follower state") && !stepped:
			stepped = true
			// Raft's main thread writes the first two just before it steps down for
			// that reason. The third comes from another goroutine, so it may only
			// have been on its way.
			switch {
			case lease:
				w.stepDown = "lease expired: it could not reach a quorum"
			case vote:
				w.stepDown = "newer term, in a vote request"
			case reply:
				w.stepDown = "newer term, in a follower's reply"
			case !strings.Contains(l, "leader-address= "):
				w.stepDown = "newer term, in the new leader's append"
			}
		case strings.Contains(l, "coordinator: WARNING — could not requeue stale jobs"):
			w.watchdog = numbered
		case strings.Contains(l, "raft: clearing log suffix"):
			w.cleared = append(w.cleared, numbered)
		case strings.Contains(l, "coordinator: requeued") || strings.Contains(l, "PERMANENTLY_FAILED"):
			w.acted = append(w.acted, numbered)
		}
	}
	return w
}

// staleAfter is the coordinator's heartbeat timeout. A leader stopped for less
// finds no job stale on waking, so its watchdog has nothing to propose.
const staleAfter = 10 * time.Second

// wakingReport says which came first on waking, stepping down or the watchdog.
// It goes by whether the watchdog's warning is there, not by where: the warning
// is printed only once the proposal has been refused, which is after the
// step-down either way.
func (lp *leaderPause) wakingReport() []string {
	w := lp.waking()
	out := []string{"stepped down because: " + w.stepDown}
	switch {
	case w.watchdog != "":
		out = append(out, "first on waking: the watchdog, which tried to requeue while the node still thought it led",
			"  "+w.watchdog)
	case lp.resumedAt-lp.pausedAt < staleAfter:
		out = append(out, fmt.Sprintf("first on waking: not tested; stopped for less than %s, no job could look stale", staleAfter))
	default:
		out = append(out, "first on waking: the step-down; the watchdog proposed nothing")
	}
	if len(w.cleared) == 0 {
		out = append(out, "entries it wrote that were discarded: none logged")
	} else {
		out = append(out, "entries it wrote that were discarded:")
		for _, l := range w.cleared {
			out = append(out, "  "+l)
		}
	}
	if w.again != "" {
		out = append(out, "it was elected again later: "+w.again)
	}
	return out
}

// checkLeaderPause: nothing the old leader tried after waking took effect. Check
// 5 backs this up from the replicated state, where a requeue that did commit
// would be a rescue with no cause.
func (h *harness) checkLeaderPause() result {
	r := result{name: "the old leader requeued and failed no job after waking", pass: true, extra: true}
	for _, l := range h.lp.waking().acted {
		r.pass = false
		r.addf("%s: %s", h.lp.oldLeader.node, strings.TrimSpace(l))
	}
	return r
}

// reportLeaderPause prints the scenario's timeline, everything the old leader
// logged after waking, and how the workers followed the leader change.
func (h *harness) reportLeaderPause() {
	lp := h.lp
	if lp == nil || lp.oldLeader == nil {
		return
	}
	fmt.Println()
	fmt.Println("Scenario evidence (leader-pause):")
	fmt.Printf("  trigger: %s\n", lp.trigger)
	fmt.Printf("  +%.1fs  SIGSTOP leader %s pid=%d\n", lp.pausedAt.Seconds(), lp.oldLeader.node, lp.oldLeader.pid)
	if lp.newLeader != nil {
		fmt.Printf("  +%.1fs  %s: %s\n", lp.electedAt.Seconds(), lp.newLeader.node, lp.elected)
	}
	if lp.resumedAt > 0 {
		fmt.Printf("  +%.1fs  SIGCONT old leader %s after %.1fs stopped\n",
			lp.resumedAt.Seconds(), lp.oldLeader.node, (lp.resumedAt - lp.pausedAt).Seconds())
	}

	// Everything the old leader logged after the pause: it should step down,
	// and any proposal it attempts (a watchdog requeue) should be refused.
	after := readLines(lp.oldLeader.log)
	if lp.pauseLine < len(after) {
		after = after[lp.pauseLine:]
	} else {
		after = nil
	}
	fmt.Println()
	fmt.Printf("  %s log after the pause (%s, %d lines):\n", lp.oldLeader.role, h.rel(lp.oldLeader.log), len(after))
	for i, l := range after {
		fmt.Printf("    %4d: %s\n", lp.pauseLine+i+1, l)
	}
	attempted := 0
	for _, l := range after {
		if strings.Contains(l, "requeue") {
			attempted++
		}
	}
	fmt.Printf("  old leader requeue lines after waking: %d\n", attempted)
	for _, l := range lp.wakingReport() {
		fmt.Printf("  %s\n", l)
	}

	// How the workers coped: redirects and errors logged after the pause.
	fmt.Println()
	fmt.Println("  Worker leader-following after the pause:")
	for _, w := range h.cl.workers {
		lines := readLines(w.log)
		start := lp.workerLine[w]
		if start > len(lines) {
			start = len(lines)
		}
		var notable []string
		for i, l := range lines[start:] {
			if strings.Contains(l, "client:") || strings.Contains(l, "error") || strings.Contains(l, "ERROR") {
				notable = append(notable, fmt.Sprintf("%4d: %s", start+i+1, l))
			}
		}
		fmt.Printf("  %s: %d redirect/error line(s)\n", h.workerLabel(w), len(notable))
		for _, l := range notable {
			fmt.Printf("    %s\n", l)
		}
	}
}
