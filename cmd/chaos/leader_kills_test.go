package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"job-queue/internal/effects"
)

// leaderKillsHarness is a spawnHarness with three coordinators, node1 leading,
// and one worker holding job j. Whenever the leader's process disappears, the
// next node logs that it leads, which stands in for an election.
func leaderKillsHarness(t *testing.T) *harness {
	t.Helper()
	h := spawnHarness(t)
	startCoordinators(t, h)
	// Restarted nodes are the scenario's, not the test's, to start.
	t.Cleanup(func() {
		for _, c := range h.cl.coords {
			if alive(c) {
				if _, err := h.kill(c); err != nil {
					t.Errorf("cleanup: %v", err)
				}
			}
		}
	})
	w := mustStartWorker(t, h)
	waitForLine(t, h, w.log, "args:") // the stand-in's last line, so ours is not overwritten
	appendLine(t, w.log, `[abcdef01] 2026/12/21 10:00:00 worker: received job id=j payload="p" retries=0 attempt=1`)

	// From here the election works only from .pids and the logs, which the
	// scenario may be writing at the same time.
	root, done := h.root, make(chan struct{})
	pidOf := func(node string) int {
		cl, err := loadPids(root)
		if err != nil {
			return 0
		}
		pid := 0
		for _, c := range cl.coords {
			if c.node == node {
				pid = c.pid // the last line is the running one
			}
		}
		return pid
	}
	// Each election gets its own second, as real ones do: a follower waits at
	// least 1 s for a silent leader. Check 5 orders them by time.
	elections := 0
	elect := func(i int) error {
		f, err := os.OpenFile(filepath.Join(root, "logs", "coordinator-"+nodeIDs[i]+".log"), os.O_WRONLY|os.O_APPEND, 0)
		if err != nil {
			return err
		}
		defer f.Close()
		elections++
		_, err = fmt.Fprintf(f, "%s %s\n", at(float64(elections)).Format("2006/01/02 15:04:05"), becameLeader)
		return err
	}
	if err := elect(0); err != nil {
		t.Fatal(err)
	}
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		leader := 0
		for {
			select {
			case <-done:
				return
			case <-time.After(5 * time.Millisecond):
			}
			if pid := pidOf(nodeIDs[leader]); pid != 0 && !exists(pid) {
				leader = (leader + 1) % len(nodeIDs)
				if err := elect(leader); err != nil {
					t.Errorf("elect: %v", err)
					return
				}
			}
		}
	}()
	t.Cleanup(func() { close(done); <-stopped })
	return h
}

func waitForLine(t *testing.T, h *harness, path, sub string) {
	t.Helper()
	ok, _ := waitFor(context.Background(), h.opt.poll, 5*time.Second, func() bool {
		n, _ := findLine(path, sub)
		return n > 0
	})
	if !ok {
		t.Fatalf("no %q in %s: %q", sub, path, readLines(path))
	}
}

// Every round kills the node then leading, brings it back, and proves all three
// nodes caught up before the next.
func TestKillLeaders(t *testing.T) {
	h := leaderKillsHarness(t)
	proofs := 0
	err := h.killLeaders(context.Background(), func(_ context.Context, nodes ...string) error {
		proofs++
		if strings.Join(nodes, " ") != strings.Join(nodeIDs, " ") {
			t.Errorf("proof %d covers %v, want every node", proofs, nodes)
		}
		if n := len(h.liveCoords()); n != len(nodeIDs) {
			t.Errorf("proof %d ran with %d nodes live", proofs, n)
		}
		if len(h.lk.rounds) != proofs {
			t.Errorf("proof %d ran after %d kills", proofs, len(h.lk.rounds))
		}
		return nil
	})
	if err != nil {
		t.Fatalf("killLeaders: %v", err)
	}
	if proofs != leaderKillRounds || len(h.lk.rounds) != leaderKillRounds || len(h.outages) != leaderKillRounds {
		t.Fatalf("%d proofs, %d kills, %d outages; want %d of each", proofs, len(h.lk.rounds), len(h.outages), leaderKillRounds)
	}
	for i, r := range h.lk.rounds {
		if want := nodeIDs[i%3]; r.old.node != want || r.next.node != nodeIDs[(i+1)%3] {
			t.Errorf("kill %d: %s then %s, want %s then %s", i+1, r.old.node, r.next.node, want, nodeIDs[(i+1)%3])
		}
		if exists(r.old.pid) {
			t.Errorf("kill %d: %s is not gone", i+1, r.old)
		}
		// The outage has to be recorded before the kill that causes it.
		if h.outages[i].from.After(r.old.killedAt) {
			t.Errorf("kill %d: outage recorded %s after the kill", i+1, h.outages[i].from.Sub(r.old.killedAt))
		}
		if len(r.inFlight) != 1 || r.inFlight[0] != (lease{"j", 1}) {
			t.Errorf("kill %d: in flight %v, want j attempt 1", i+1, r.inFlight)
		}
	}
	// The new leader's line, not an older one from an earlier turn as leader,
	// ends each outage.
	for i, o := range h.rescueEvidence().outages {
		if want := h.lk.rounds[i].next.log; o.log != want || o.line <= h.outages[i].logAt[want] {
			t.Errorf("outage %d ends at %s:%d, want a line after %d in %s", i+1, o.log, o.line, h.outages[i].logAt[want], want)
		}
	}
	if res := h.checkLeaderKills(); !res.pass {
		t.Errorf("scenario check failed: %v", res.evidence)
	}
	if len(h.liveCoords()) != len(nodeIDs) || len(h.liveWorkers()) != 1 {
		t.Errorf("%d coordinators and %d workers live, want 3 and 1", len(h.liveCoords()), len(h.liveWorkers()))
	}
}

// A node that never catches up stops the kills and fails the run, but the
// checks still get to run.
func TestKillLeadersStopsWhenANodeDoesNotCatchUp(t *testing.T) {
	h := leaderKillsHarness(t)
	proofs := 0
	err := h.killLeaders(context.Background(), func(context.Context, ...string) error {
		if proofs++; proofs == 2 {
			return errors.New("marker not applied on node2")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("killLeaders = %v, want the checks to run", err)
	}
	if len(h.lk.rounds) != 2 {
		t.Fatalf("%d kills, want none after the second", len(h.lk.rounds))
	}
	res := h.checkLeaderKills()
	text := strings.Join(res.evidence, "\n")
	for _, want := range []string{"marker not applied on node2", "2 of 5 leaders killed", "kill 2: catch-up not proved"} {
		if res.pass || !strings.Contains(text, want) {
			t.Errorf("pass=%t, evidence lacks %q:\n%s", res.pass, want, text)
		}
	}
}

// Ctrl-C is not a failed scenario.
func TestKillLeadersInterrupted(t *testing.T) {
	h := leaderKillsHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	err := h.killLeaders(ctx, func(ctx context.Context, _ ...string) error {
		cancel()
		return ctx.Err()
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want the cancellation", err)
	}
}

func TestWaitForLeaderTimesOut(t *testing.T) {
	h := spawnHarness(t)
	startCoordinators(t, h)
	if _, err := h.waitForLeader(context.Background(), 100*time.Millisecond); !errors.Is(err, errNoLeader) {
		t.Fatalf("no leader: err = %v, want errNoLeader", err)
	}
	appendLine(t, h.cl.coords[0].log, becameLeader)
	appendLine(t, h.cl.coords[1].log, becameLeader)
	if _, err := h.waitForLeader(context.Background(), 100*time.Millisecond); !errors.Is(err, errTwoLeaders) {
		t.Fatalf("two leaders: err = %v, want errTwoLeaders", err)
	}
}

func TestCheckLeaderKills(t *testing.T) {
	// Kills 10 s apart, each caught up 5 s after its own.
	build := func(n int) *harness {
		h := &harness{lk: &leaderKills{}}
		for i := 0; i < n; i++ {
			sec := float64(10 * i)
			h.lk.rounds = append(h.lk.rounds, &leaderRound{
				old: &proc{node: "node1", killedAt: at(sec)}, next: &proc{node: "node2"}, caughtUpAt: at(sec + 5)})
		}
		return h
	}
	if r := build(5).checkLeaderKills(); !r.pass || !r.extra {
		t.Fatalf("a clean run: pass=%t extra=%t %v", r.pass, r.extra, r.evidence)
	}
	for _, tc := range []struct {
		name  string
		n     int
		spoil func(*leaderKills)
		want  string
	}{
		{"too few kills", 4, func(*leaderKills) {}, "4 of 5 leaders killed"},
		{"no new leader", 5, func(lk *leaderKills) { lk.rounds[4].next = nil }, "kill 5: no new leader"},
		{"never caught up", 5, func(lk *leaderKills) { lk.rounds[1].caughtUpAt = time.Time{} }, "kill 2: catch-up not proved"},
		{"killed too soon", 5, func(lk *leaderKills) { lk.rounds[2].caughtUpAt = at(31) },
			"kill 4 came before the nodes had caught up from kill 3"},
	} {
		h := build(tc.n)
		tc.spoil(h.lk)
		if r := h.checkLeaderKills(); r.pass || !strings.Contains(strings.Join(r.evidence, "\n"), tc.want) {
			t.Errorf("%s: pass=%t evidence=%v, want %q", tc.name, r.pass, r.evidence, tc.want)
		}
	}
}

// The report names every rescue that happened with no worker dead, and leaves
// the verdict on it to check 5.
func TestLeaderKillsReport(t *testing.T) {
	r := newRescueRun(t)
	n1, n2 := r.h.cl.coords[0], r.h.cl.coords[1]
	// j's dispatch was lost with node1; k's worker gave up reporting; x has no
	// cause.
	r.receive(1, 3, "k", 1)
	r.receive(2, 3, "x", 1)
	r.dispatch(1, 5, "j", 1)
	r.outage(5.5)
	n1.killedAt = at(5.5)
	r.finish(1, 6, "k")
	r.elect(2, 8)
	r.w(1, 23, "CompleteJob error for id=k attempt=1: gave up")
	r.requeue(2, 20, "j", "k", "x")
	for _, j := range []string{"j", "k", "x"} {
		r.completed(j, 2, 1)
	}
	r.h.lk = &leaderKills{rounds: []*leaderRound{{
		old: n1, inFlight: []lease{{"k", 1}, {"x", 1}}, next: n2, elected: "12: " + becameLeader, electedAt: at(8),
		restartedAt: at(8.5), caughtUpAt: at(9),
	}}}
	st := &state{ref: r.rows, records: []effects.Record{{JobID: "k"}, {JobID: "k"}, {JobID: "j"}}}

	text := strings.Join(r.h.leaderKillsReport(st), "\n")
	for _, want := range []string{
		"+5.5s  kill 1: leader node1 pid=0, 2 job(s) in flight [k attempt 1 x attempt 1]",
		"new leader node2 after 2.5s (12: coordinator: became leader)",
		"node1 restarted, all nodes caught up 0.5s later",
		"rescues: 3; 1 poll reply lost in an outage; 1 report lost or late in an outage; 1 without exactly one cause",
		"j attempt 1, with no worker dead: poll reply lost in an outage (outage: test)",
		"k attempt 1, with no worker dead: report lost or late in an outage (worker-1",
		"x attempt 1: fits 0 causes, so check 5 fails",
		"jobs dispatched more than once: 3",
		"jobs whose work finished more than once: 1",
		"jobs that hit the rescue cap: 0",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("report lacks %q", want)
		}
	}
	if t.Failed() {
		t.Logf("report:\n%s", text)
	}
}
