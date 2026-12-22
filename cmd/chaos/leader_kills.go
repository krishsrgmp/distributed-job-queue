package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// The leader-kills scenario SIGKILLs the leader several times in one run. Each
// time it waits for a new leader, restarts the old node on its old data, and
// proves all three nodes have caught up before the next kill. Without that
// proof a second kill could leave one good node, which is a quorum loss and a
// different test.
//
// No worker dies, but a job can still be rescued: a leader can commit a dispatch
// and die before answering the worker that asked for it. Check 5 has to tie each
// such rescue to an outage.

const leaderKillRounds = 5

// leaderKills records what the leader-kills scenario did, for the report.
type leaderKills struct {
	rounds []*leaderRound
	failed string // why the kills stopped early, or ""
}

// leaderRound is one kill and the recovery from it.
type leaderRound struct {
	old      *proc   // the leader that was killed
	inFlight []lease // what workers held just before the kill

	next      *proc // the leader elected after it
	elected   string
	electedAt time.Time // when the harness saw that line, within a poll of it

	restartedAt time.Time // just before the old node was started again
	caughtUpAt  time.Time // zero if that was never proved
}

func (h *harness) runLeaderKills(ctx context.Context) error {
	return h.killLeaders(ctx, h.proveCaughtUp)
}

// killLeaders is runLeaderKills with the catch-up proof passed in, since it
// needs a real cluster.
//
// It returns an error if the harness could not do its part. If the cluster did
// not do its part, with no new leader or a node that did not catch up, it stops
// killing and lets the checks run, so the failure comes with their evidence.
func (h *harness) killLeaders(ctx context.Context, prove func(context.Context, ...string) error) error {
	lk := &leaderKills{}
	h.lk = lk

	ok, err := waitFor(ctx, h.opt.poll, 30*time.Second, func() bool { return len(h.heldLeases()) > 0 })
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("leader-kills: no worker received a job within 30s")
	}

	stop := func(format string, args ...any) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		lk.failed = fmt.Sprintf(format, args...)
		h.logf("leader-kills: %s; no more kills", lk.failed)
		return nil
	}
	for n := 1; n <= leaderKillRounds; n++ {
		leader, err := h.waitForLeader(ctx, electionTimeout)
		if err != nil {
			return stop("before kill %d: %v", n, err)
		}
		r := &leaderRound{old: leader, inFlight: h.heldLeases()}
		h.startOutage(fmt.Sprintf("leader %s killed (kill %d)", leader.node, n))
		if _, err := h.kill(leader); err != nil {
			return fmt.Errorf("leader-kills: %w", err)
		}
		lk.rounds = append(lk.rounds, r)
		h.logf("leader-kills: kill %d: leader %s, with %d job(s) in flight", n, leader.node, len(r.inFlight))

		if r.next, err = h.waitForLeader(ctx, electionTimeout); err != nil {
			return stop("after kill %d: %v", n, err)
		}
		r.electedAt = time.Now()
		if lines := linesWith(r.next.log, becameLeader); len(lines) > 0 {
			r.elected = strings.TrimSpace(lines[len(lines)-1])
		}
		h.logf("leader-kills: %s leads, %.1fs after the kill", r.next.node, r.electedAt.Sub(leader.killedAt).Seconds())

		r.restartedAt = time.Now()
		if _, err := h.restartCoordinator(leader.node); err != nil {
			return fmt.Errorf("leader-kills: %w", err)
		}
		if err := prove(ctx, nodeIDs...); err != nil {
			return stop("after kill %d: not every node caught up: %v", n, err)
		}
		r.caughtUpAt = time.Now()
		h.logf("leader-kills: all nodes caught up %.1fs after %s restarted", r.caughtUpAt.Sub(r.restartedAt).Seconds(), leader.node)
	}
	return nil
}

// waitForLeader waits until exactly one running coordinator leads.
func (h *harness) waitForLeader(ctx context.Context, timeout time.Duration) (*proc, error) {
	var leader *proc
	var last error
	ok, err := waitFor(ctx, h.opt.poll, timeout, func() bool {
		leader, last = h.currentLeader()
		return last == nil
	})
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("no single leader within %s: %w", timeout, last)
	}
	return leader, nil
}

// heldLeases returns the attempts that live workers' logs show received and not
// yet ended.
func (h *harness) heldLeases() []lease {
	var out []lease
	for _, w := range h.liveWorkers() {
		hs := readHoldings(w)
		if len(hs) > 0 && hs[len(hs)-1].end == stillHeld {
			out = append(out, hs[len(hs)-1].lease)
		}
	}
	return out
}

// reportLeaderKills prints each round, and every rescue.
func (h *harness) reportLeaderKills(st *state) {
	if h.lk == nil {
		return
	}
	fmt.Println()
	for _, l := range h.leaderKillsReport(st) {
		fmt.Println(l)
	}
}

func (h *harness) leaderKillsReport(st *state) []string {
	out := []string{"Scenario evidence (leader-kills):"}
	addf := func(format string, args ...any) { out = append(out, "  "+fmt.Sprintf(format, args...)) }

	for i, r := range h.lk.rounds {
		addf("%s  kill %d: leader %s pid=%d, %d job(s) in flight %v", h.at(r.old.killedAt.UnixNano()), i+1,
			r.old.node, r.old.pid, len(r.inFlight), r.inFlight)
		if r.next == nil {
			addf("    no new leader")
			continue
		}
		addf("    new leader %s after %.1fs (%s)", r.next.node, r.electedAt.Sub(r.old.killedAt).Seconds(), r.elected)
		if r.caughtUpAt.IsZero() {
			addf("    %s restarted, catch-up not proved", r.old.node)
			continue
		}
		addf("    %s restarted, all nodes caught up %.1fs later", r.old.node, r.caughtUpAt.Sub(r.restartedAt).Seconds())
	}

	for _, l := range h.rescueReport(st) {
		addf("%s", l)
	}
	return out
}

// rescueReport lists the run's rescues, naming each that happened with no worker
// dead, and counts the jobs that ran again. Check 5 gives the verdict on them.
func (h *harness) rescueReport(st *state) []string {
	var out []string
	addf := func(format string, args ...any) { out = append(out, fmt.Sprintf(format, args...)) }
	ev := h.rescueEvidence()
	rescues := ev.explain(ev.rescuedIn(st.ref))
	addf("%s", tallyRescues(rescues))
	for _, rs := range rescues {
		switch {
		case len(rs.matches) != 1:
			addf("  %s: fits %d causes, so check 5 fails", rs.lease, len(rs.matches))
		case !rs.matches[0].cause.byHarness():
			addf("  %s, with no worker dead: %s (%s)", rs.lease, rs.matches[0].cause, rs.matches[0].detail)
		}
	}
	rr := countReruns(st)
	addf("jobs dispatched more than once: %d", rr.redispatched)
	addf("jobs whose work finished more than once: %d", rr.refinished)
	addf("jobs that hit the rescue cap: %d", len(rr.capped))
	return out
}

// checkLeaderKills: every planned kill happened, each was followed by a new
// leader, and the old node was proved caught up before the next one.
func (h *harness) checkLeaderKills() result {
	r := result{name: fmt.Sprintf("%d leaders killed, every node caught up before each next kill", leaderKillRounds),
		pass: true, extra: true}
	fail := func(format string, args ...any) {
		r.pass = false
		r.addf(format, args...)
	}
	if h.lk.failed != "" {
		fail("stopped early: %s", h.lk.failed)
	}
	if n := len(h.lk.rounds); n != leaderKillRounds {
		fail("%d of %d leaders killed", n, leaderKillRounds)
	}
	for i, x := range h.lk.rounds {
		switch {
		case x.next == nil:
			fail("kill %d: no new leader", i+1)
		case x.caughtUpAt.IsZero():
			fail("kill %d: catch-up not proved", i+1)
		case i+1 < len(h.lk.rounds) && !h.lk.rounds[i+1].old.killedAt.After(x.caughtUpAt):
			fail("kill %d came before the nodes had caught up from kill %d", i+2, i+1)
		}
	}
	return r
}
