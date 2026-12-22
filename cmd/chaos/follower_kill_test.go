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

	"job-queue/internal/store"
	pb "job-queue/proto"
)

const (
	snapshotLine = "2026-12-21T10:02:00.000-0500 [INFO]  raft: snapshot complete up to: index="
	restoredLine = "2026/12/21 10:03:00 fsm: restored 60 job(s) from snapshot"
	// Raft says this on a follower that never led.
	raftLostLine = "2026-12-21T10:00:00.000-0500 [DEBUG] raft: lost leadership because received a requestVote with a newer term"
)

// followerKillHarness is a spawnHarness with three coordinators, node1 leading
// with a snapshot of its own, and n unfinished jobs in node1's database. The
// function it returns completes the next job.
func followerKillHarness(t *testing.T, n int) (*harness, func() error) {
	t.Helper()
	h := spawnHarness(t)
	startCoordinators(t, h)
	// A restarted node is the scenario's, not the test's, to start.
	t.Cleanup(func() {
		for _, c := range h.cl.coords {
			if alive(c) {
				if _, err := h.kill(c); err != nil {
					t.Errorf("cleanup: %v", err)
				}
			}
		}
	})
	appendLine(t, h.cl.coords[0].log, "2026/12/21 10:00:00 "+becameLeader)
	appendLine(t, h.cl.coords[0].log, snapshotLine+"1030") // the leader's own does not count

	if err := os.Mkdir(filepath.Join(h.root, "data", "node1"), 0o755); err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(dbPath(h.root, "node1"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("job-%02d", i)
		h.submitted = append(h.submitted, id)
		if err := st.Save(&pb.Job{Id: id, Payload: []byte("p"), Status: pb.JobStatus_RUNNING}); err != nil {
			t.Fatal(err)
		}
	}
	h.submittedAt = time.Now()
	next := 0
	return h, func() error {
		next++
		return st.UpdateStatus(&pb.Job{Id: fmt.Sprintf("job-%02d", next-1), Status: pb.JobStatus_COMPLETED})
	}
}

func resultText(rs []result) (pass bool, text string) {
	pass = true
	for _, r := range rs {
		pass = pass && r.pass
		text += fmt.Sprintf("%t %s\n  %s\n", r.pass, r.name, strings.Join(r.evidence, "\n  "))
	}
	return pass, text
}

func soon() time.Time { return time.Now().Add(5 * time.Second) }

func TestKillFollower(t *testing.T) {
	h, complete := followerKillHarness(t, 100)
	victim := h.cl.coords[2]
	appendLine(t, victim.log, raftLostLine)
	appendLine(t, victim.log, snapshotLine+"1031")

	// A job completes every 20 ms, before, during and after.
	done, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		for i := 0; i < 90; i++ {
			select {
			case <-done:
				return
			case <-time.After(20 * time.Millisecond):
			}
			if err := complete(); err != nil {
				t.Errorf("complete: %v", err)
				return
			}
		}
	}()
	defer func() { close(done); <-stopped }()

	const down = 500 * time.Millisecond
	err := h.killFollower(context.Background(), soon(), down, func(_ context.Context, nodes ...string) error {
		if strings.Join(nodes, " ") != strings.Join(nodeIDs, " ") || len(h.liveCoords()) != len(nodeIDs) {
			t.Errorf("proof covers %v with %d nodes live, want all three", nodes, len(h.liveCoords()))
		}
		// What the real node logs as it starts, Raft's DEBUG line included.
		appendLine(t, victim.log, restoredLine)
		appendLine(t, victim.log, raftLostLine)
		return nil
	})
	if err != nil {
		t.Fatalf("killFollower: %v", err)
	}

	fk := h.fk
	if fk.victim != victim || fk.leader != h.cl.coords[0] || fk.index != "1031" {
		t.Fatalf("killed %v at index %s under %v, want node3 at 1031 under node1", fk.victim, fk.index, fk.leader)
	}
	if exists(victim.pid) || h.cl.coords[2] != fk.restarted || !alive(fk.restarted) {
		t.Fatalf("%s was not replaced by a running %s", victim, fk.restarted)
	}
	if got := fk.restartedAt.Sub(victim.killedAt); got < down {
		t.Errorf("down for %s, want at least %s", got, down)
	}
	if len(h.outages) != 0 {
		t.Errorf("a follower's death was recorded as an outage: %v", h.outages)
	}
	if pass, text := resultText(h.checkFollowerKill()); !pass {
		t.Errorf("checks failed:\n%s", text)
	}
	report := strings.Join(h.followerKillReport(), "\n")
	for _, want := range []string{"SIGKILL follower node3", "leader is node1", "snapshot index: 1031", "jobs restored from it: 60", "catch-up: 0."} {
		if !strings.Contains(report, want) {
			t.Errorf("report lacks %q:\n%s", want, report)
		}
	}
}

// Without a follower's snapshot the scenario fails and kills nothing.
func TestKillFollowerNeedsASnapshot(t *testing.T) {
	prove := func(context.Context, ...string) error { return errors.New("must not be called") }
	for _, tc := range []struct {
		name string
		jobs int
		by   time.Duration
		want string
	}{
		{"none in time", 1, 200 * time.Millisecond, "no follower had a snapshot"},
		{"the jobs ran out first", 0, 5 * time.Second, "every job finished before any follower had a snapshot"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, _ := followerKillHarness(t, tc.jobs)
			before := pidsFile(t, h)
			if err := h.killFollower(context.Background(), time.Now().Add(tc.by), time.Second, prove); err != nil {
				t.Fatalf("killFollower = %v, want the checks to run", err)
			}
			if n := len(h.liveCoords()); n != len(nodeIDs) || pidsFile(t, h) != before {
				t.Errorf("%d nodes live, .pids %q; want nothing killed or started", n, pidsFile(t, h))
			}
			rs := h.checkFollowerKill()
			if pass, text := resultText(rs); pass || len(rs) != 1 || !strings.Contains(text, tc.want) {
				t.Errorf("want one failure saying %q, got:\n%s", tc.want, text)
			}
			if report := strings.Join(h.followerKillReport(), "\n"); !strings.Contains(report, tc.want) {
				t.Errorf("report lacks %q:\n%s", tc.want, report)
			}
		})
	}
}

func TestKillFollowerNotCaughtUpOrInterrupted(t *testing.T) {
	h, _ := followerKillHarness(t, 1)
	appendLine(t, h.cl.coords[1].log, snapshotLine+"1031")
	err := h.killFollower(context.Background(), soon(), 0, func(context.Context, ...string) error {
		return errors.New("marker not applied on node2")
	})
	if err != nil {
		t.Fatalf("killFollower = %v, want the checks to run", err)
	}
	if pass, text := resultText(h.checkFollowerKill()); pass || !strings.Contains(text, "marker not applied on node2") {
		t.Errorf("want a failure naming the marker, got:\n%s", text)
	}

	// Ctrl-C while the follower is down is not a failed scenario.
	h, _ = followerKillHarness(t, 1)
	appendLine(t, h.cl.coords[1].log, snapshotLine+"1031")
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if err := h.killFollower(ctx, soon(), time.Minute, nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("err = %v, want the interruption", err)
	}
}

func TestCheckFollowerKill(t *testing.T) {
	for _, tc := range []struct {
		name  string
		spoil func(t *testing.T, h *harness)
		fails string // the one check that must fail, or "" for none
	}{
		{"clean", func(*testing.T, *harness) {}, ""},
		{"raft's own leadership lines", func(t *testing.T, h *harness) {
			appendLine(t, h.cl.coords[2].log, raftLostLine)
		}, ""},
		{"another node became leader", func(t *testing.T, h *harness) {
			appendLine(t, h.cl.coords[2].log, "2026/12/21 10:03:00 "+becameLeader)
		}, "leadership did not change"},
		{"the leader stepped down", func(t *testing.T, h *harness) {
			appendLine(t, h.cl.coords[0].log, "2026/12/21 10:03:00 "+lostLeadership)
		}, "leadership did not change"},
		{"the restarted node took over", func(t *testing.T, h *harness) {
			appendLine(t, h.cl.coords[1].log, "2026/12/21 10:03:00 "+becameLeader)
		}, "leadership did not change"},
		{"only the dead process restored", func(_ *testing.T, h *harness) {
			h.fk.restarted.logStart = len(readLines(h.fk.restarted.log))
		}, "restored its jobs"},
		{"nothing in the snapshot", func(t *testing.T, h *harness) {
			h.fk.restarted.logStart = len(readLines(h.fk.restarted.log))
			appendLine(t, h.fk.restarted.log, "2026/12/21 10:03:00 fsm: restored 0 job(s) from snapshot")
		}, "restored its jobs"},
		{"no job completed", func(_ *testing.T, h *harness) { h.fk.doneAtRestart = h.fk.doneAtKill }, "jobs kept completing"},
		{"never caught up", func(_ *testing.T, h *harness) { h.fk.caughtUpAt = time.Time{} }, "restarted and caught up"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRescueRun(t) // node1 leads
			h := r.h
			node2 := h.cl.coords[1]
			appendLine(t, node2.log, restoredLine)
			h.fk = &followerKill{leader: h.cl.coords[0], victim: node2, restarted: node2,
				leadership:  map[string]int{h.cl.coords[0].log: 1},
				restartedAt: at(20), caughtUpAt: at(21), doneAtKill: 10, doneAtRestart: 50}
			tc.spoil(t, h)

			failed := 0
			rs := h.checkFollowerKill()
			_, text := resultText(rs)
			for _, res := range rs {
				if !res.extra {
					t.Errorf("%q would be numbered with checks 1-5", res.name)
				}
				if res.pass {
					continue
				}
				failed++
				if tc.fails == "" || !strings.Contains(res.name, tc.fails) {
					t.Errorf("unexpected failure: %s", res.name)
				}
			}
			if want := min(len(tc.fails), 1); failed != want {
				t.Errorf("%d checks failed, want %d", failed, want)
			}
			if t.Failed() {
				t.Log(text)
			}
		})
	}
}
