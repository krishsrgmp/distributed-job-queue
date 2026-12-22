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

var errNotLeader = errors.New("not leader; no leader elected yet, retry shortly")

// quorumStandIn answers submits as the cluster would, going by which of the
// harness's coordinator processes are alive. node1 leads whenever two are. Its
// fields make it misbehave.
type quorumStandIn struct {
	t       *testing.T
	h       *harness
	db      *store.Store // node1's
	ids     map[string]string
	pending *pb.Job // logged by node1 and not committed

	lost, back bool
	calls      []string // "node payload live-nodes", in order
	aloneCalls int
	made       int // jobs created

	landStray    bool // node1 logs the first submit it gets alone
	failNext     int  // fail this many submits once writes have resumed and the probe is in
	neverLost    bool
	neverResumes bool
	acksAlone    bool
	forgetsKeys  bool
	alone        func(n int) // called on each submit without a quorum, from 1
}

func (c *quorumStandIn) ready(_ context.Context, node string) error {
	if node != "node1" || len(c.h.liveCoords()) != 3 {
		c.t.Errorf("connected to %s with %d nodes live, want node1 before any kill", node, len(c.h.liveCoords()))
	}
	return nil
}

func (c *quorumStandIn) save(key string, payload []byte) string {
	c.made++
	id := fmt.Sprintf("job-%d", c.made)
	if err := c.db.Save(&pb.Job{Id: id, Payload: payload, IdempotencyKey: key}); err != nil {
		c.t.Errorf("save: %v", err)
	}
	c.ids[key] = id
	return id
}

func (c *quorumStandIn) submit(_ context.Context, node, key string, payload []byte) answer {
	live := len(c.h.liveCoords())
	c.calls = append(c.calls, fmt.Sprintf("%s %s %d", node, payload, live))
	log := c.h.cl.coords[0].log
	if live < 2 {
		c.aloneCalls++
		if !c.lost {
			c.lost = true
			if !c.neverLost {
				appendLine(c.t, log, at(1).Format("2006/01/02 15:04:05 ")+lostLeadership)
			}
			if c.landStray {
				c.pending = &pb.Job{IdempotencyKey: key, Payload: payload}
			}
		}
		if c.alone != nil {
			c.alone(c.aloneCalls)
		}
		if c.acksAlone && c.aloneCalls == 3 {
			return answer{id: "phantom"}
		}
		return answer{err: errNotLeader}
	}
	if c.neverResumes || node != "node1" {
		return answer{err: errNotLeader}
	}
	if !c.back {
		c.back = true
		appendLine(c.t, log, at(40).Format("2006/01/02 15:04:05 ")+becameLeader)
		if c.pending != nil {
			c.save(c.pending.IdempotencyKey, c.pending.Payload)
		}
	} else if c.failNext > 0 {
		c.failNext--
		return answer{err: errNotLeader}
	}
	if id, ok := c.ids[key]; ok && !c.forgetsKeys {
		return answer{id: id, dedup: true}
	}
	return answer{id: c.save(key, payload)}
}

var testTimes = quorumTimes{
	down: 600 * time.Millisecond, stepDown: 500 * time.Millisecond, settle: 50 * time.Millisecond,
	submitEvery: 100 * time.Millisecond, compareEvery: 50 * time.Millisecond, resume: 500 * time.Millisecond,
}

// quorumHarness is a spawnHarness with three coordinators, node1 leading, one
// job already in node1's database, and one worker holding it.
func quorumHarness(t *testing.T) (*harness, *quorumStandIn) {
	t.Helper()
	h := spawnHarness(t)
	h.start = t0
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
	for _, c := range h.cl.coords {
		waitForLine(t, h, c.log, "args:")
	}
	appendLine(t, h.cl.coords[0].log, "2026/12/21 10:00:00 "+becameLeader)

	w := mustStartWorker(t, h)
	waitForLine(t, h, w.log, "args:")
	appendLine(t, w.log, `[abcdef01] 2026/12/21 10:00:00 worker: received job id=j payload="p" retries=0 attempt=1`)

	if err := os.Mkdir(filepath.Join(h.root, "data", "node1"), 0o755); err != nil {
		t.Fatal(err)
	}
	db, err := store.Open(dbPath(h.root, "node1"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if err := db.Save(&pb.Job{Id: "j", Payload: []byte("p"), Status: pb.JobStatus_RUNNING, Attempt: 1}); err != nil {
		t.Fatal(err)
	}
	h.submitted = []string{"j"}
	return h, &quorumStandIn{t: t, h: h, db: db, ids: map[string]string{}}
}

func proved(context.Context, ...string) error { return nil }

func quorumState(t *testing.T, h *harness) *state {
	t.Helper()
	rows, err := snapshot(dbPath(h.root, "node1"))
	if err != nil {
		t.Fatal(err)
	}
	return &state{ref: rows, refNode: "node1"}
}

func TestLoseQuorum(t *testing.T) {
	h, c := quorumHarness(t)
	c.landStray = true
	w := h.cl.workers[0]
	c.alone = func(n int) {
		if n == 1 {
			// Committed just before the outage, and answered before the baseline.
			appendLine(t, w.log, "[abcdef01] 2026/12/21 10:00:01 worker: coordinator acknowledged completion id=j attempt=1")
		}
	}
	proofs := 0
	err := h.loseQuorum(context.Background(), testTimes, c, func(_ context.Context, nodes ...string) error {
		proofs++
		if strings.Join(nodes, " ") != strings.Join(nodeIDs, " ") || len(h.liveCoords()) != 3 {
			t.Errorf("proof covers %v with %d nodes live, want all three", nodes, len(h.liveCoords()))
		}
		return nil
	})
	if err != nil {
		t.Fatalf("loseQuorum: %v", err)
	}
	ql := h.ql
	if ql.failed != "" || proofs != 1 {
		t.Fatalf("failed=%q after %d proofs", ql.failed, proofs)
	}

	// Both followers, and only they, were killed and replaced.
	if ql.survivor != h.cl.coords[0] || !alive(ql.survivor) || ql.survivor.killedAt != (time.Time{}) {
		t.Errorf("the survivor %s was touched", ql.survivor)
	}
	for i, f := range ql.followers {
		if exists(f.pid) || h.cl.coords[i+1] != ql.restarted[i] || !alive(ql.restarted[i]) {
			t.Errorf("%s was not killed and replaced", f)
		}
	}
	if got := ql.restartedAt[0].Sub(ql.followers[1].killedAt); got < testTimes.down {
		t.Errorf("first restart %s after the second kill, want at least %s", got, testTimes.down)
	}
	// Quorum goes with the second kill, not the first.
	if len(h.outages) != 1 || h.outages[0].from.Before(ql.followers[0].killedAt) || h.outages[0].from.After(ql.followers[1].killedAt) {
		t.Errorf("outages %v, want one between the kills", h.outages)
	}
	if o := h.rescueEvidence().outages[0]; o.log != ql.survivor.log || !o.to.Equal(at(40)) {
		t.Errorf("outage ends at %v in %s, want the election after the restart", o.to, o.log)
	}

	// The stray goes first, to the survivor alone. The probe and the resubmits
	// run with two nodes up.
	if len(c.calls) == 0 || c.calls[0] != "node1 chaos-stray 1" {
		t.Fatalf("calls start with %q", c.calls)
	}
	if n := len(ql.submits); n < 3 {
		t.Errorf("%d submits during the outage, want several", n)
	}
	for _, call := range c.calls {
		if strings.HasSuffix(call, " 1") && !strings.HasPrefix(call, "node1 ") || strings.HasSuffix(call, " 3") {
			t.Errorf("call %q: want only the survivor while it is alone, and nothing once all are back", call)
		}
	}
	if ql.stray.first.err != nil || !ql.stray.first.dedup || !strings.HasPrefix(ql.strayVerdict(), "landed") {
		t.Errorf("stray: %s (%s)", ql.strayVerdict(), ql.stray.first)
	}
	for _, s := range ql.submits {
		if s.first.dedup || !s.again.dedup {
			t.Errorf("%s: first resubmit %s, second %s", s.payload, s.first, s.again)
		}
	}

	// Every job is known to check 1 exactly once: j, the probe, the stray and
	// the outage submits.
	seen := map[string]int{}
	for _, id := range h.submitted {
		seen[id]++
	}
	st := quorumState(t, h)
	if len(seen) != len(h.submitted) || len(st.ref) != len(seen) || len(seen) != len(ql.submits)+3 {
		t.Errorf("submitted %v for %d rows and %d outage submits", h.submitted, len(st.ref), len(ql.submits))
	}

	rs := h.checkQuorumLoss(st)
	if pass, text := resultText(rs); !pass || len(rs) != 6 {
		t.Errorf("want six passing checks, got:\n%s", text)
	}
	for _, r := range rs {
		if !r.extra {
			t.Errorf("%q would be numbered with checks 1-5", r.name)
		}
	}
	report := strings.Join(h.quorumLossReport(st), "\n")
	for _, want := range []string{"SIGKILL follower node2", "SIGKILL follower node3", "node1 pid=", "[j attempt 1]",
		"stepped down", "refused: not leader", "first write acknowledged, by node1", "stray submit: landed",
		"of which 0 already had a job", "catch-up: all nodes", "rescues: 0"} {
		if !strings.Contains(report, want) {
			t.Errorf("report lacks %q", want)
		}
	}
	if t.Failed() {
		t.Logf("report:\n%s", report)
	}
}

// Only the stray's first resubmit can say whether it landed, and none of the
// three outcomes fails the run.
func TestStrayVerdict(t *testing.T) {
	for _, tc := range []struct {
		name  string
		set   func(c *quorumStandIn)
		wants string
	}{
		{"missed", func(*quorumStandIn) {}, "missed"},
		{"landed, but the first resubmit failed", func(c *quorumStandIn) { c.landStray, c.failNext = true, 1 }, "unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, c := quorumHarness(t)
			tc.set(c)
			if err := h.loseQuorum(context.Background(), testTimes, c, proved); err != nil {
				t.Fatal(err)
			}
			if v := h.ql.strayVerdict(); !strings.HasPrefix(v, tc.wants) {
				t.Errorf("verdict %q, want %s", v, tc.wants)
			}
			if pass, text := resultText(h.checkQuorumLoss(quorumState(t, h))); !pass {
				t.Errorf("checks failed:\n%s", text)
			}
		})
	}
}

// Each way the cluster can misbehave fails the checks it should and no others.
func TestLoseQuorumFailures(t *testing.T) {
	for _, tc := range []struct {
		name  string
		set   func(h *harness, c *quorumStandIn)
		prove func(context.Context, ...string) error
		fails []string // substrings of the names of the checks that must fail
		want  string   // must appear in the evidence
	}{
		{name: "a write acknowledged alone",
			set:   func(_ *harness, c *quorumStandIn) { c.acksAlone = true },
			fails: []string{"no submit was acknowledged"}, want: "ACKNOWLEDGED id=phantom"},
		{name: "a worker received a job",
			set: func(h *harness, c *quorumStandIn) {
				c.alone = func(n int) {
					if n == 3 {
						appendLine(c.t, h.cl.workers[0].log, `[abcdef01] 2026/12/21 10:00:09 worker: received job id=k payload="p" retries=0 attempt=1`)
					}
				}
			},
			fails: []string{"no worker received"}, want: "worker: received job id=k"},
		{name: "a report was acknowledged",
			set: func(h *harness, c *quorumStandIn) {
				c.alone = func(n int) {
					if n == 3 {
						appendLine(c.t, h.cl.workers[0].log, `[abcdef01] 2026/12/21 10:00:09 worker: coordinator acknowledged failure id=j attempt=1`)
					}
				}
			},
			fails: []string{"no worker received"}, want: "acknowledged failure id=j"},
		{name: "the survivor's rows changed, then changed back",
			set: func(_ *harness, c *quorumStandIn) {
				c.alone = func(n int) {
					status := pb.JobStatus_RUNNING
					if n == 3 {
						status = pb.JobStatus_COMPLETED
					}
					if err := c.db.UpdateStatus(&pb.Job{Id: "j", Status: status, Attempt: 1}); err != nil {
						c.t.Error(err)
					}
				}
			},
			fails: []string{"rows did not change"}, want: "status=COMPLETED"},
		{name: "a key makes a second job",
			set:   func(_ *harness, c *quorumStandIn) { c.forgetsKeys = true },
			fails: []string{"exactly one job"}, want: "want the same id, deduplicated=true"},
		{name: "writes never resume",
			set:   func(_ *harness, c *quorumStandIn) { c.neverResumes = true },
			fails: []string{"both followers", "writes resumed"}, want: "no write acknowledged within"},
		{name: "a node does not catch up",
			set:   func(*harness, *quorumStandIn) {},
			prove: func(context.Context, ...string) error { return errors.New("marker not applied on node3") },
			fails: []string{"both followers"}, want: "marker not applied on node3"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, c := quorumHarness(t)
			tc.set(h, c)
			prove := proved
			if tc.prove != nil {
				prove = tc.prove
			}
			if err := h.loseQuorum(context.Background(), testTimes, c, prove); err != nil {
				t.Fatalf("loseQuorum = %v, want the checks to run", err)
			}
			st := quorumState(t, h)
			rs := h.checkQuorumLoss(st)
			_, text := resultText(rs)
			failed := 0
			for _, r := range rs {
				if r.pass {
					continue
				}
				failed++
				expected := false
				for _, f := range tc.fails {
					expected = expected || strings.Contains(r.name, f)
				}
				if !expected {
					t.Errorf("unexpected failure: %s", r.name)
				}
			}
			if failed != len(tc.fails) || !strings.Contains(text, tc.want) {
				t.Errorf("%d checks failed, want %d, with %q in the evidence", failed, len(tc.fails), tc.want)
			}
			if t.Failed() {
				t.Logf("%s\n%s", text, strings.Join(h.quorumLossReport(st), "\n"))
			}
		})
	}
}

// A leader that never steps down leaves no baseline to judge by.
func TestLoseQuorumNeedsAStepDown(t *testing.T) {
	h, c := quorumHarness(t)
	c.neverLost = true
	if err := h.loseQuorum(context.Background(), testTimes, c, proved); err != nil {
		t.Fatal(err)
	}
	st := quorumState(t, h)
	rs := h.checkQuorumLoss(st)
	if pass, text := resultText(rs); pass || len(rs) != 1 || !strings.Contains(text, "did not step down") {
		t.Errorf("want one failure, got:\n%s", text)
	}
	h.quorumLossReport(st) // must cope with a run cut short
}

// Ctrl-C during the outage is not a failed scenario.
func TestLoseQuorumInterrupted(t *testing.T) {
	h, c := quorumHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c.alone = func(n int) {
		if n == 3 {
			cancel()
		}
	}
	tm := testTimes
	tm.down = time.Minute
	if err := h.loseQuorum(ctx, tm, c, proved); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want the cancellation", err)
	}
	if h.ql.failed != "" {
		t.Errorf("an interrupt was recorded as a failure: %s", h.ql.failed)
	}
}

// If the poll and the election straddle the outage, the job is dispatched with
// no line for it, and check 5 ties the rescue to this scenario's outage.
func TestQuorumLossCausesInCheck5(t *testing.T) {
	r := newRescueRun(t)
	r.receive(1, 1, "k", 1)
	r.finish(1, 3, "k")
	r.outage(2.5)
	r.coord(1, 3, "lost leadership — standing by as a follower")
	r.w(1, 20, "CompleteJob error for id=k attempt=1: gave up")
	r.elect(1, 34)
	r.requeue(1, 45, "k", "p") // p was polled into the survivor's log as the quorum went
	r.dispatch(1, 46, "k", 2)
	r.dispatch(1, 47, "p", 2)
	r.completed("k", 2, 1)
	r.completed("p", 2, 1)
	res := r.check()
	text := strings.Join(res.evidence, "\n")
	for _, want := range []string{"1 report lost or late in an outage", "1 poll reply lost in an outage"} {
		if !res.pass || !strings.Contains(text, want) {
			t.Errorf("pass=%t, evidence lacks %q:\n%s", res.pass, want, text)
		}
	}
}
