package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"job-queue/internal/store"
	pb "job-queue/proto"
)

// failoverStandIn answers probes as the survivors of a killed leader would: the
// next node takes over once the leader's process has been gone for electIn. Its
// submits come from two goroutines, so it goes only by PIDs taken beforehand.
type failoverStandIn struct {
	t       *testing.T
	h       *harness
	electIn time.Duration
	trial   int

	// Misbehaviour. slow holds up every answer from a node that is not going to
	// lead; the rest change what the new leader says.
	slow      time.Duration
	never     bool // nobody takes over
	early     bool // the next node takes writes before the kill
	wrongID   bool
	fresh     bool // deduplicated=false
	slowTrial int  // this trial takes five times as long

	mu        sync.Mutex
	leader    int // index in nodeIDs
	leaderPID int
	goneAt    time.Time // when the leader was first seen gone
	electedAt []time.Time
	closed    int
	readied   []string
}

func (s *failoverStandIn) dial() (submitter, func() error) {
	leader, err := s.h.currentLeader()
	if err != nil {
		s.t.Errorf("dial: %v", err)
		return s, func() error { return nil }
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.trial++
	s.goneAt = time.Time{}
	s.leaderPID = leader.pid
	for i, n := range nodeIDs {
		if n == leader.node {
			s.leader = i
		}
	}
	return s, func() error { s.mu.Lock(); defer s.mu.Unlock(); s.closed++; return nil }
}

func (s *failoverStandIn) ready(_ context.Context, node string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !exists(s.leaderPID) {
		s.t.Errorf("trial %d: connected to %s only after the kill", s.trial, node)
	}
	s.readied = append(s.readied, fmt.Sprintf("%d %s", s.trial, node))
	return nil
}

func (s *failoverStandIn) submit(ctx context.Context, node, key string, payload []byte) answer {
	if key != "key-1" || string(payload) != "payload-1" {
		s.t.Errorf("probe sent key %q payload %q, want job 1's", key, payload)
	}
	next := nodeIDs[(s.leader+1)%len(nodeIDs)]
	if node != next {
		select {
		case <-ctx.Done():
			return answer{err: ctx.Err()}
		case <-time.After(s.slow):
		}
		return answer{err: errNotLeader}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.goneAt.IsZero() && !exists(s.leaderPID) {
		s.goneAt = time.Now()
	}
	wait := s.electIn
	if s.trial == s.slowTrial {
		wait *= 5
	}
	if !s.early && (s.never || s.goneAt.IsZero() || time.Since(s.goneAt) < wait) {
		return answer{err: errNotLeader}
	}
	if len(s.electedAt) < s.trial {
		s.electedAt = append(s.electedAt, time.Now())
		log := filepath.Join(s.h.root, "logs", "coordinator-"+next+".log")
		appendLine(s.t, log, "2026-12-21T10:00:00.000-0500 [INFO]  raft: entering candidate state: node=x term=2")
		appendLine(s.t, log, at(float64(s.trial)).Format("2006/01/02 15:04:05 ")+becameLeader)
	}
	a := answer{id: "job-1", dedup: !s.fresh}
	if s.wrongID {
		a.id = "job-9"
	}
	return a
}

// failoverHarness is a spawnHarness with three coordinators, node1 leading, and
// job 1 finished.
func failoverHarness(t *testing.T, trials int) (*harness, *failoverStandIn) {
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
	if err := os.Mkdir(filepath.Join(h.root, "data", "node1"), 0o755); err != nil {
		t.Fatal(err)
	}
	db, err := store.Open(dbPath(h.root, "node1"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if err := db.Save(&pb.Job{Id: "job-1", Payload: []byte("payload-1"), Status: pb.JobStatus_COMPLETED, Attempt: 1}); err != nil {
		t.Fatal(err)
	}
	h.submitted, h.submittedAt = []string{"job-1"}, time.Now()
	h.firstKey, h.firstPayload = "key-1", []byte("payload-1")
	h.opt.trials, h.opt.deadline = trials, 10*time.Second
	return h, &failoverStandIn{t: t, h: h, electIn: 150 * time.Millisecond}
}

func noGap() time.Duration { return 0 }

func TestTimeFailovers(t *testing.T) {
	const trials = 4
	h, s := failoverHarness(t, trials)
	s.slowTrial = 2
	// One answer from the other survivor outlasts any trial. It must not hold up
	// the probes to the node that takes over, or the end of the trial.
	s.slow = 20 * time.Second
	proofs, gaps := 0, 0
	err := h.timeFailovers(context.Background(), 5*time.Second,
		func() time.Duration { gaps++; return 50 * time.Millisecond }, s.dial,
		func(_ context.Context, nodes ...string) error {
			proofs++
			if strings.Join(nodes, " ") != strings.Join(nodeIDs, " ") || len(h.liveCoords()) != len(nodeIDs) {
				t.Errorf("proof %d covers %v with %d nodes live", proofs, nodes, len(h.liveCoords()))
			}
			return nil
		})
	if err != nil {
		t.Fatalf("timeFailovers: %v", err)
	}
	ft := h.ft
	if len(ft.trials) != trials || proofs != trials || gaps != trials-1 || len(h.outages) != trials || s.closed != trials {
		t.Fatalf("%d trials, %d proofs, %d gaps, %d outages, %d sets of connections closed", len(ft.trials), proofs, gaps, len(h.outages), s.closed)
	}
	if want := "1 node2,1 node3,2 node1,2 node3,3 node1,3 node2,4 node2,4 node3"; strings.Join(s.readied, ",") != want {
		t.Errorf("connected to %v, want both survivors afresh each trial", s.readied)
	}
	for i, tr := range ft.trials {
		if tr.old.node != nodeIDs[i%3] || tr.write.node != nodeIDs[(i+1)%3] || exists(tr.old.pid) {
			t.Errorf("trial %d: killed %s, written by %s", i+1, tr.old.node, tr.write.node)
		}
		// Measured independently: the stand-in's own election time. The clock
		// must cover all of it, and add no more than a probe interval and some
		// scheduling.
		truth := s.electedAt[i].Sub(tr.old.killedAt)
		if tr.took < truth || tr.took > truth+250*time.Millisecond {
			t.Errorf("trial %d: took %s, but the node took over after %s", i+1, tr.took, truth)
		}
		want := s.electIn
		if i+1 == s.slowTrial {
			want *= 5
		}
		if tr.took < want || tr.took > want+time.Second {
			t.Errorf("trial %d: took %s, want about %s", i+1, tr.took, want)
		}
		if r := tr.write; r.refusedAt.IsZero() || !r.refusedAt.Before(r.sentAt) || r.tries < 3 {
			t.Errorf("trial %d: last refusal at %v, %d probes", i+1, r.refusedAt, r.tries)
		}
		if h.outages[i].from.After(tr.old.killedAt) || tr.campaign != 1 {
			t.Errorf("trial %d: outage from %v, %d campaigns", i+1, h.outages[i].from, tr.campaign)
		}
	}
	// The slow trial counts like any other.
	if _, _, hi, n := ft.summary(); n != trials || hi != ft.trials[1].took {
		t.Errorf("summary covers %d trials with max %s, want all, and trial 2's %s", n, hi, ft.trials[1].took)
	}
	if r := h.checkFailoverTime(); !r.pass || !r.extra {
		t.Errorf("pass=%t extra=%t %v", r.pass, r.extra, r.evidence)
	}
	report := strings.Join(h.failoverTimeReport(&state{}), "\n")
	for _, tr := range ft.trials {
		for _, want := range []string{fmt.Sprintf("%.3fs", tr.took.Seconds()), tr.old.killedAt.Format("15:04:05.000")} {
			if !strings.Contains(report, want) {
				t.Errorf("report lacks %s", want)
			}
		}
	}
	if !strings.Contains(report, "4 trial(s): min ") {
		t.Errorf("report lacks the summary")
	}
	if t.Failed() {
		t.Logf("report:\n%s", report)
	}
}

// A trial that goes wrong stops the run, stays in the record and fails the check.
func TestTimeFailoversFailures(t *testing.T) {
	for _, tc := range []struct {
		name   string
		set    func(*failoverStandIn)
		prove  error
		want   string
		timed  int // trials in the summary
		report string
	}{
		{"no write", func(s *failoverStandIn) { s.never = true }, nil, "no write acknowledged within", 0, "NO WRITE"},
		{"another job's id", func(s *failoverStandIn) { s.wrongID = true }, nil, "returned job job-9", 1, "stopped early"},
		{"not deduplicated", func(s *failoverStandIn) { s.fresh = true }, nil, "deduplicated=false", 1, "stopped early"},
		{"written before the kill", func(s *failoverStandIn) { s.early = true }, nil, "sent before the kill", 1, "stopped early"},
		{"not caught up", func(*failoverStandIn) {}, errors.New("marker not applied on node1"), "marker not applied on node1", 1, "not proved"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, s := failoverHarness(t, 3)
			tc.set(s)
			err := h.timeFailovers(context.Background(), 600*time.Millisecond, noGap, s.dial,
				func(context.Context, ...string) error { return tc.prove })
			if err != nil {
				t.Fatalf("timeFailovers = %v, want the checks to run", err)
			}
			if len(h.ft.trials) != 1 {
				t.Fatalf("%d trials recorded, want the bad one and no more", len(h.ft.trials))
			}
			r := h.checkFailoverTime()
			text := strings.Join(r.evidence, "\n")
			if r.pass || !strings.Contains(text, tc.want) || !strings.Contains(text, "1 of 3 trials ran") {
				t.Errorf("pass=%t, want %q in:\n%s", r.pass, tc.want, text)
			}
			if _, _, _, n := h.ft.summary(); n != tc.timed {
				t.Errorf("summary covers %d trials, want %d", n, tc.timed)
			}
			if report := strings.Join(h.failoverTimeReport(&state{}), "\n"); !strings.Contains(report, tc.report) {
				t.Errorf("report lacks %q:\n%s", tc.report, report)
			}
		})
	}
}

// Ctrl-C while no node leads is not a failed scenario, and leaves no probe
// running.
func TestTimeFailoversInterrupted(t *testing.T) {
	h, s := failoverHarness(t, 3)
	s.never, s.slow = true, time.Minute
	ctx, cancel := context.WithTimeout(context.Background(), 700*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := h.timeFailovers(ctx, time.Minute, noGap, s.dial, proved)
	if !errors.Is(err, context.DeadlineExceeded) || h.ft.failed != "" || time.Since(start) > 5*time.Second {
		t.Fatalf("err = %v, failed = %q after %s; want the interruption", err, h.ft.failed, time.Since(start))
	}
}

// The trials wait for the first jobs, and kill nothing if those never finish.
func TestTimeFailoversNeedsAQuietCluster(t *testing.T) {
	h, s := failoverHarness(t, 3)
	h.submitted = append(h.submitted, "never-finishes")
	h.opt.deadline = 200 * time.Millisecond
	if err := h.timeFailovers(context.Background(), time.Second, noGap, s.dial, proved); err != nil {
		t.Fatal(err)
	}
	if r := h.checkFailoverTime(); r.pass || len(h.ft.trials) != 0 || len(h.liveCoords()) != 3 {
		t.Errorf("pass=%t with %d trials and %d nodes live", r.pass, len(h.ft.trials), len(h.liveCoords()))
	}
}

// scripted answers each probe after a set delay, and acknowledges the last.
type scripted struct {
	delays []time.Duration
	sent   []time.Time
}

func (s *scripted) ready(context.Context, string) error { return nil }
func (s *scripted) submit(context.Context, string, string, []byte) answer {
	s.sent = append(s.sent, time.Now())
	n := len(s.sent)
	time.Sleep(s.delays[n-1])
	if n == len(s.delays) {
		return answer{id: "job-1", dedup: true}
	}
	return answer{err: errNotLeader}
}

// Probes go out every 25 ms. One that takes longer is followed at once, not by
// another full wait.
func TestProbeCadence(t *testing.T) {
	s := &scripted{delays: make([]time.Duration, 21)}
	r := probeUntilWritten(context.Background(), s, "node1", "k", nil)
	if took := r.sentAt.Sub(s.sent[0]); r.tries != 21 || took < 480*time.Millisecond || took > time.Second {
		t.Errorf("%d probes over %s, want 21 over about 500ms", r.tries, took)
	}
	if r.node != "node1" || r.refusedAt.After(s.sent[19]) || r.gotAt.Before(r.sentAt) {
		t.Errorf("result %+v does not describe the last two probes", r)
	}

	// 21 answers of 30 ms: about 600 ms back to back, and 1.1 s with a full wait
	// after each.
	s = &scripted{}
	for i := 0; i < 21; i++ {
		s.delays = append(s.delays, 30*time.Millisecond)
	}
	r = probeUntilWritten(context.Background(), s, "node1", "k", nil)
	if took := r.sentAt.Sub(s.sent[0]); took > 900*time.Millisecond {
		t.Errorf("21 slow probes took %s, want them back to back", took)
	}
}

func TestFailoverSummary(t *testing.T) {
	build := func(ds ...int) *failoverTime {
		ft := &failoverTime{}
		for _, d := range ds {
			tr := &failoverTrial{took: time.Duration(d) * time.Millisecond}
			if d > 0 {
				tr.write.node = "node1"
			}
			ft.trials = append(ft.trials, tr)
		}
		return ft
	}
	for _, tc := range []struct {
		in             []int // 0 is a trial with no write
		lo, median, hi int
		n              int
	}{
		{nil, 0, 0, 0, 0},
		{[]int{0}, 0, 0, 0, 0},
		{[]int{1500}, 1500, 1500, 1500, 1},
		{[]int{4000, 1000, 2000}, 1000, 2000, 4000, 3},
		{[]int{4000, 1000, 3000, 2000}, 1000, 2500, 4000, 4},
		{[]int{4000, 0, 1000, 2000}, 1000, 2000, 4000, 3},
	} {
		ft := build(tc.in...)
		lo, median, hi, n := ft.summary()
		if lo.Milliseconds() != int64(tc.lo) || median.Milliseconds() != int64(tc.median) || hi.Milliseconds() != int64(tc.hi) || n != tc.n {
			t.Errorf("%v: %s %s %s over %d", tc.in, lo, median, hi, n)
		}
		for i, d := range tc.in {
			if ft.trials[i].took.Milliseconds() != int64(d) {
				t.Errorf("%v: summary reordered the trials", tc.in)
			}
		}
	}
}

func TestTrialGapsAndFlags(t *testing.T) {
	a, again, other := newTrialGaps(7), newTrialGaps(7), newTrialGaps(8)
	same := 0
	for i := 0; i < 1000; i++ {
		g := a()
		if g != again() || g < time.Second || g > 5*time.Second {
			t.Fatalf("gap %d: %s; want 1-5s, and the same for the same seed", i, g)
		}
		if g == other() {
			same++
		}
	}
	if same == 1000 {
		t.Error("two seeds gave the same gaps")
	}
	if o, err := parseFlags([]string{"--scenario", "failover-time"}); err != nil || o.trials != 20 || o.seed == 0 {
		t.Errorf("defaults: trials=%d seed=%d %v", o.trials, o.seed, err)
	}
	if _, err := parseFlags([]string{"--scenario", "failover-time", "--trials", "0"}); err == nil {
		t.Error("--trials 0 was accepted")
	}
}
