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
// another node to win the election, then resumes the old leader. Every exit
// path leaves the leader resumed: here on success, through cleanup otherwise.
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
	if err := h.sig.send(leader, syscall.SIGCONT); err != nil {
		return err
	}
	lp.resumedAt = time.Since(h.start)
	h.logf("leader-pause: resumed old leader %s after %.1fs stopped", leader.node, (lp.resumedAt - lp.pausedAt).Seconds())
	return nil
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
