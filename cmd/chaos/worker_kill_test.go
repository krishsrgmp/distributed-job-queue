package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"job-queue/internal/effects"
	"job-queue/internal/store"
	pb "job-queue/proto"
)

// The seed fixes when kills fall and which slot each hits.
func TestKillSchedule(t *testing.T) {
	const every, slots, n = 10 * time.Second, 4, 1000
	type kill struct {
		at   time.Duration
		slot int
	}
	draw := func(seed int64) []kill {
		s := newKillSchedule(seed, every, slots)
		var out []kill
		for i := 0; i < n; i++ {
			at, slot := s.next()
			out = append(out, kill{at, slot})
		}
		return out
	}

	a, again, other := draw(7), draw(7), draw(8)
	same := 0
	hits := map[int]int{}
	var prev time.Duration
	for i, k := range a {
		if k != again[i] {
			t.Fatalf("kill %d differs between two runs of one seed: %v, %v", i, k, again[i])
		}
		if k == other[i] {
			same++
		}
		if gap := k.at - prev; gap < every/2 || gap > every*3/2 {
			t.Fatalf("kill %d comes %s after the last, want 0.5-1.5 times %s", i, gap, every)
		}
		prev = k.at
		hits[k.slot]++
	}
	if same == n {
		t.Fatal("two seeds gave one schedule")
	}
	if avg := prev / n; avg < 9500*time.Millisecond || avg > 10500*time.Millisecond {
		t.Errorf("average gap %s, want about %s", avg, every)
	}
	for slot := 0; slot < slots; slot++ {
		if hits[slot] < n/slots/2 {
			t.Errorf("slot %d hit %d times in %d", slot, hits[slot], n)
		}
	}
	if len(hits) != slots {
		t.Errorf("slots hit: %v, want %d of them", hits, slots)
	}
}

func TestWorkerKillFlags(t *testing.T) {
	o, err := parseFlags([]string{"--scenario", "worker-kill"})
	if err != nil || o.killEvery != 10*time.Second || o.seed == 0 {
		t.Fatalf("defaults: kill-every=%s seed=%d err=%v, want 10s and a seed from the clock", o.killEvery, o.seed, err)
	}
	// 0 is a seed like any other when it is given.
	o, err = parseFlags([]string{"--scenario", "worker-kill", "--seed", "0", "--kill-every", "5s"})
	if err != nil || o.killEvery != 5*time.Second || o.seed != 0 {
		t.Fatalf("explicit: kill-every=%s seed=%d err=%v, want 5s and 0", o.killEvery, o.seed, err)
	}
	if _, err := parseFlags([]string{"--scenario", "worker-kill", "--kill-every", "0s"}); err == nil {
		t.Fatal("--kill-every 0s was accepted")
	}
}

// workerKillHarness is a spawnHarness with coordinators, n workers and one job,
// whose row on node1 it returns a setter for.
func workerKillHarness(t *testing.T, n int) (*harness, func(pb.JobStatus) error) {
	t.Helper()
	h := spawnHarness(t)
	startCoordinators(t, h)
	for i := 0; i < n; i++ {
		mustStartWorker(t, h)
	}
	if err := os.Mkdir(filepath.Join(h.root, "data", "node1"), 0o755); err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(dbPath(h.root, "node1"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	job := &pb.Job{Id: "j", Payload: []byte("p"), Status: pb.JobStatus_RUNNING}
	if err := st.Save(job); err != nil {
		t.Fatal(err)
	}
	// Save never changes a row that is already there.
	set := func(s pb.JobStatus) error {
		job.Status = s
		return st.UpdateStatus(job)
	}
	h.submitted, h.submittedAt = []string{"j"}, time.Now()
	h.opt.seed, h.opt.killEvery, h.opt.deadline = 42, 300*time.Millisecond, 15*time.Second
	// Replacements are the scenario's, not the test's, to start.
	t.Cleanup(func() {
		for _, w := range h.cl.workers {
			if alive(w) {
				if _, err := h.kill(w); err != nil {
					t.Errorf("cleanup: %v", err)
				}
			}
		}
	})
	return h, set
}

// Each kill takes the worker then in the scheduled slot and puts one
// replacement there. The kills stop once every job is terminal.
func TestRunWorkerKill(t *testing.T) {
	const slots, enough = 3, 5
	h, set := workerKillHarness(t, slots)
	originals := append([]*proc{}, h.cl.workers...)

	// .pids gains a line per replacement, so it counts the kills.
	pids := filepath.Join(h.root, ".pids")
	finished := make(chan error, 1)
	go func() {
		for {
			b, _ := os.ReadFile(pids)
			if strings.Count(string(b), "worker ") >= slots+enough {
				finished <- set(pb.JobStatus_COMPLETED)
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()
	if err := h.runWorkerKill(context.Background()); err != nil {
		t.Fatalf("runWorkerKill: %v", err)
	}
	kills := h.wk.kills
	if len(kills) < enough || len(kills) > enough+1 {
		t.Fatalf("%d kills, want them to stop soon after %d", len(kills), enough)
	}
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
	inSlot := append([]*proc{}, originals...)
	sched := newKillSchedule(h.opt.seed, h.opt.killEvery, slots)
	for i, k := range kills {
		if _, slot := sched.next(); k.slot != slot {
			t.Fatalf("kill %d hit slot %d, but the seed says %d", i, k.slot, slot)
		}
		if k.victim != inSlot[k.slot] {
			t.Fatalf("kill %d took %s, but slot %d held %s", i, k.victim, k.slot, inSlot[k.slot])
		}
		if k.victim.killedAt.IsZero() || exists(k.victim.pid) {
			t.Fatalf("kill %d: %s is not gone", i, k.victim)
		}
		inSlot[k.slot] = k.replacement
	}
	for i, w := range inSlot {
		if !alive(w) || h.wk.slots[i] != w {
			t.Errorf("slot %d: %s alive=%t, recorded as %s", i, w, alive(w), h.wk.slots[i])
		}
	}
	if len(h.liveWorkers()) != slots || len(h.cl.workers) != slots+len(kills) {
		t.Errorf("%d live of %d workers, want %d of %d", len(h.liveWorkers()), len(h.cl.workers), slots, slots+len(kills))
	}
	if got := h.unexpectedExits(); len(got) != 0 {
		t.Errorf("unexpected exits: %v", got)
	}
	if len(h.liveCoords()) != len(nodeIDs) {
		t.Errorf("a coordinator was harmed: %d live", len(h.liveCoords()))
	}
}

// A run that killed nobody has shown nothing, so it must not reach the checks.
func TestWorkerKillNeedsAKill(t *testing.T) {
	h, set := workerKillHarness(t, 2)
	if err := set(pb.JobStatus_COMPLETED); err != nil {
		t.Fatal(err)
	}
	if err := h.runWorkerKill(context.Background()); err == nil || !strings.Contains(err.Error(), "before the first kill") {
		t.Fatalf("err = %v, want a refusal", err)
	}
	if n := len(h.liveWorkers()); n != 2 {
		t.Fatalf("%d live workers, want both", n)
	}
}

// Jobs that never finish must not keep the kills going past the deadline.
func TestWorkerKillStopsAtTheDeadline(t *testing.T) {
	h, _ := workerKillHarness(t, 2)
	h.opt.deadline = time.Second
	start := time.Now()
	if err := h.runWorkerKill(context.Background()); err != nil {
		t.Fatalf("runWorkerKill: %v", err)
	}
	if took := time.Since(start); took > 10*time.Second || len(h.wk.kills) == 0 {
		t.Fatalf("stopped after %s and %d kills, want about 1s and at least one", took, len(h.wk.kills))
	}
	if n := len(h.liveWorkers()); n != 2 {
		t.Fatalf("%d live workers, want 2", n)
	}
}

// The report says what each kill hit and counts what followed.
func TestWorkerKillReport(t *testing.T) {
	r := newRescueRun(t)
	for i := 4; i <= 6; i++ {
		w := newWorkerProc(r.h.root, i)
		r.h.cl.workers = append(r.h.cl.workers, w)
		r.h.workerIDs[w] = "0000000" + string(rune('0'+i))
	}
	r.h.opt.seed, r.h.opt.killEvery = 42, 5*time.Second
	r.h.wk = &workerKill{}
	kill := func(n int, sec float64) {
		w := r.worker(n)
		r.kill(n, sec)
		r.h.wk.kills = append(r.h.wk.kills, slotKill{victim: w, held: heldAt(readHoldings(w), len(readLines(w.log)))})
	}
	st := &state{}
	ran := func(job string) {
		st.records = append(st.records, effects.Record{JobID: job, Outcome: effects.OutcomeSuccess})
	}

	// a: the work finished, the worker died before reporting, and it ran again.
	r.receive(1, 1, "a", 1)
	r.finish(1, 3, "a")
	ran("a")
	kill(1, 3)
	r.receive(6, 14, "a", 2)
	r.ack(6, 16, "a", 2)
	ran("a")
	r.completed("a", 2, 1)
	// b: completed, but the worker died before logging the answer.
	r.receive(2, 1, "b", 1)
	r.finish(2, 4, "b")
	ran("b")
	kill(2, 4)
	r.completed("b", 1, 0)
	// c: rescued three times, once mid-poll.
	r.receive(3, 5, "c", 1)
	kill(3, 6)
	r.dispatch(1, 20, "c", 2)
	kill(4, 20)
	r.receive(5, 35, "c", 3)
	kill(5, 36)
	r.capped("c")
	// The last worker held nothing.
	kill(6, 40)

	st.ref = r.rows
	text := strings.Join(r.h.workerKillReport(st), "\n")
	for _, want := range []string{
		"seed=42, a kill every 5s on average",
		"kill 1, slot 1: worker-1[00000001] pid=0 holding a attempt 1, which was rescued",
		"holding b attempt 1, whose completion had already been accepted",
		"mid-poll: dispatched c attempt 2, never received, rescued",
		"kill 6, slot 1: worker-6[00000006] pid=0 holding nothing",
		"kills: 6 (4 of a worker holding a job, 2 of one holding nothing)",
		"rescues: 4; 3 worker killed holding it; 1 worker killed mid-poll",
		"jobs dispatched more than once: 2",
		"jobs whose work finished more than once: 1",
		"jobs that hit the rescue cap: 1 (c)",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("report lacks %q", want)
		}
	}
	if res := r.check(); !res.pass {
		t.Errorf("check 5 failed: %v", res.evidence)
	}
	if t.Failed() {
		t.Logf("report:\n%s", text)
	}
}
