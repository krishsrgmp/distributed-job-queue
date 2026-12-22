package main

import (
	"context"
	"errors"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"
)

// stoppedByPS reports whether ps shows pid stopped by a signal.
func stoppedByPS(pid int) bool {
	out, _ := exec.Command("ps", "-o", "state=", "-p", strconv.Itoa(pid)).Output()
	return strings.HasPrefix(strings.TrimSpace(string(out)), "T")
}

// leaderPauseHarness is a spawnHarness with three coordinators, node1 leading,
// and one worker executing a job. The function it returns waits until node1 is
// stopped, then has node2 log that it leads.
func leaderPauseHarness(t *testing.T) (*harness, func()) {
	t.Helper()
	h := spawnHarness(t)
	startCoordinators(t, h)
	for _, c := range h.cl.coords {
		waitForLine(t, h, c.log, "args:")
	}
	appendLine(t, h.cl.coords[0].log, "2026/12/21 10:00:00 "+becameLeader)
	w := mustStartWorker(t, h)
	waitForLine(t, h, w.log, "args:")
	appendLine(t, w.log, "[abcdef01] 2026/12/21 10:00:00 worker: executing job id=j attempt=1 (simulated work for 4s)")

	pid, log := h.cl.coords[0].pid, h.cl.coords[1].log
	return h, func() {
		for i := 0; i < 500 && !stoppedByPS(pid); i++ {
			time.Sleep(10 * time.Millisecond)
		}
		appendLine(t, log, "2026/12/21 10:00:02 "+becameLeader)
	}
}

// The hold counts from the new election, the old leader stays stopped for all of
// it, and it is resumed afterwards. Without the flag it is resumed at once.
func TestLeaderHold(t *testing.T) {
	for _, hold := range []time.Duration{0, 800 * time.Millisecond} {
		t.Run(hold.String(), func(t *testing.T) {
			h, elect := leaderPauseHarness(t)
			h.opt.leaderHold = hold
			old := h.cl.coords[0]
			done := make(chan bool)
			go func() {
				elect()
				time.Sleep(hold / 2)
				done <- hold == 0 || stoppedByPS(old.pid)
			}()
			if err := h.runLeaderPause(context.Background()); err != nil {
				t.Fatalf("runLeaderPause: %v", err)
			}
			if !<-done {
				t.Error("the old leader was running halfway through the hold")
			}
			lp := h.lp
			if held := lp.resumedAt - lp.electedAt; held < hold || held > hold+time.Second {
				t.Errorf("held for %s after the election, want %s", held, hold)
			}
			if lp.oldLeader != old || lp.newLeader != h.cl.coords[1] || lp.wakeLine != len(readLines(old.log)) {
				t.Errorf("old %v, new %v, wake line %d", lp.oldLeader, lp.newLeader, lp.wakeLine)
			}
			if h.sig.isStopped(old) || stoppedByPS(old.pid) || !alive(old) {
				t.Error("the old leader was not resumed")
			}
			if len(h.outages) != 1 {
				t.Errorf("%d outages, want 1", len(h.outages))
			}
		})
	}
}

// Ctrl-C during the hold ends the scenario, and cleanup's resume finds the old
// leader still to be resumed.
func TestLeaderHoldInterrupted(t *testing.T) {
	h, elect := leaderPauseHarness(t)
	h.opt.leaderHold = time.Minute
	old := h.cl.coords[0]
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		elect()
		time.Sleep(300 * time.Millisecond)
		cancel()
	}()
	if err := h.runLeaderPause(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want the cancellation", err)
	}
	if !h.sig.isStopped(old) {
		t.Fatal("the old leader is not recorded as stopped, so cleanup would leave it so")
	}
	if err := h.sig.resumeAll(); err != nil || stoppedByPS(old.pid) {
		t.Fatalf("resumeAll: %v; still stopped: %t", err, stoppedByPS(old.pid))
	}
}

func TestWaking(t *testing.T) {
	const (
		raftTime = "2026-12-21T10:00:20.000-0500 "
		goTime   = "2026/12/21 10:00:20 "
		lease    = raftTime + "[WARN]  raft: failed to contact quorum of nodes, stepping down"
		vote     = raftTime + "[DEBUG] raft: lost leadership because received a requestVote with a newer term"
		reply    = raftTime + `[ERROR] raft: peer has newer term, stopping replication: peer="{Voter node2 127.0.0.1:51052}"`
		follow   = raftTime + `[INFO]  raft: entering follower state: follower="Node at 127.0.0.1:51051 [Follower]" leader-address= leader-id=`
		followed = raftTime + `[INFO]  raft: entering follower state: follower="Node at 127.0.0.1:51051 [Follower]" leader-address=127.0.0.1:51052 leader-id=node2`
		refused  = goTime + "coordinator: WARNING — could not requeue stale jobs: rpc error: code = FailedPrecondition desc = not leader"
		clearing = raftTime + "[WARN]  raft: clearing log suffix: from=52 to=53"
		requeued = goTime + "coordinator: requeued 1 job(s) with no heartbeat for 10s+: [j]"
		failed   = goTime + "coordinator: job j PERMANENTLY_FAILED: abandoned"
		lost     = goTime + lostLeadership
		again    = goTime + becameLeader
	)
	for _, tc := range []struct {
		name    string
		before  []string // logged before the pause
		after   []string
		stopped time.Duration
		pass    bool
		want    []string // must appear in the report
	}{
		{"lease, watchdog too late", nil, []string{lease, follow, lost}, 17 * time.Second, true,
			[]string{"because: lease expired", "first on waking: the step-down", "discarded: none"}},
		// The warning always follows the step-down in the log, whichever acted first.
		{"watchdog first", nil, []string{lease, follow, lost, refused, clearing}, 17 * time.Second, true,
			[]string{"because: lease expired", "first on waking: the watchdog", "could not requeue", "from=52 to=53"}},
		{"a short pause tests nothing", nil, []string{lease, follow, lost}, 2 * time.Second, true,
			[]string{"first on waking: not tested"}},
		{"newer term in a vote request", nil, []string{vote, follow}, 17 * time.Second, true, []string{"newer term, in a vote request"}},
		{"newer term in a reply", nil, []string{reply, follow}, 17 * time.Second, true, []string{"newer term, in a follower's reply"}},
		{"newer term in an append", nil, []string{followed}, 17 * time.Second, true, []string{"newer term, in the new leader's append"}},
		{"a reply on its way when the lease expired", nil, []string{reply, lease, follow}, 17 * time.Second, true, []string{"because: lease expired"}},
		{"only the first step-down counts", nil, []string{lease, follow, vote, followed}, 17 * time.Second, true, []string{"because: lease expired"}},
		{"it never stepped down", nil, nil, 17 * time.Second, true, []string{"because: not logged"}},
		{"it requeued a job", nil, []string{requeued, lease, follow}, 17 * time.Second, false, nil},
		{"it failed a job", nil, []string{failed, lease, follow}, 17 * time.Second, false, nil},
		{"it requeued before the pause", []string{requeued, failed}, []string{lease, follow}, 17 * time.Second, true, nil},
		{"it requeued once elected again", nil, []string{lease, follow, lost, again, requeued, failed}, 17 * time.Second, true,
			[]string{"it was elected again later"}},
		{"it requeued, then was elected again", nil, []string{requeued, lease, follow, lost, again}, 17 * time.Second, false, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRescueRun(t) // node1 leads
			old := r.h.cl.coords[0]
			for _, l := range tc.before {
				appendLine(t, old.log, l)
			}
			r.h.lp = &leaderPause{oldLeader: old, wakeLine: len(readLines(old.log)), pausedAt: time.Second, resumedAt: time.Second + tc.stopped}
			for _, l := range tc.after {
				appendLine(t, old.log, l)
			}
			res := r.h.checkLeaderPause()
			if res.pass != tc.pass || !res.extra || res.pass != (len(res.evidence) == 0) {
				t.Errorf("pass=%t extra=%t evidence=%v, want pass=%t", res.pass, res.extra, res.evidence, tc.pass)
			}
			report := strings.Join(r.h.lp.wakingReport(), "\n")
			for _, want := range tc.want {
				if !strings.Contains(report, want) {
					t.Errorf("report lacks %q:\n%s", want, report)
				}
			}
		})
	}
}

// The hold is off unless asked for, so a plain leader-pause is still the control
// that was recorded.
func TestLeaderHoldFlag(t *testing.T) {
	if o, err := parseFlags([]string{"--scenario", "leader-pause"}); err != nil || o.leaderHold != 0 {
		t.Errorf("default hold %s, %v", o.leaderHold, err)
	}
	if o, err := parseFlags([]string{"--scenario", "leader-pause", "--leader-hold", "15s"}); err != nil || o.leaderHold != 15*time.Second {
		t.Errorf("explicit hold %s, %v", o.leaderHold, err)
	}
	if _, err := parseFlags([]string{"--scenario", "leader-pause", "--leader-hold", "-1s"}); err == nil {
		t.Error("a negative hold was accepted")
	}
}
