package main

import (
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"job-queue/internal/effects"
	pb "job-queue/proto"
)

// Worker lines carry no index, so they map to worker-N.log by order.
func TestLoadPidsMatchesWorkersByLineOrder(t *testing.T) {
	root := t.TempDir()
	pids := "coordinator-node1 101\ncoordinator-node2 102\ncoordinator-node3 103\nworker 201\nworker 202\n"
	if err := os.WriteFile(filepath.Join(root, ".pids"), []byte(pids), 0o644); err != nil {
		t.Fatal(err)
	}
	cl, err := loadPids(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(cl.coords) != 3 || len(cl.workers) != 2 {
		t.Fatalf("got %d coordinators, %d workers", len(cl.coords), len(cl.workers))
	}
	if c := cl.coords[1]; c.node != "node2" || c.pid != 102 || c.log != filepath.Join(root, "logs", "coordinator-node2.log") ||
		c.bin != filepath.Join(root, "bin", "coordinator") {
		t.Errorf("coordinator 2 = %+v", c)
	}
	if w := cl.workers[1]; w.pid != 202 || w.index != 2 || w.log != filepath.Join(root, "logs", "worker-2.log") ||
		w.bin != filepath.Join(root, "bin", "worker") {
		t.Errorf("worker 2 = %+v", w)
	}
}

// A PID not running the expected binary must never be signaled. The test
// process itself stands in for a recycled PID.
func TestSignalerRefusesForeignPID(t *testing.T) {
	s := newSignaler(t.Logf)
	p := &proc{role: "worker-1", pid: os.Getpid(), bin: "/nonexistent/bin/worker"}
	if err := s.send(p, syscall.SIGSTOP); err == nil {
		t.Fatal("send to a foreign PID succeeded")
	}
	if s.isStopped(p) {
		t.Fatal("refused PID recorded as stopped")
	}
}

func TestFailedIsNotTerminal(t *testing.T) {
	rows := []row{{ID: "a", Status: pb.JobStatus_COMPLETED}, {ID: "b", Status: pb.JobStatus_FAILED}}
	if allTerminal(rows, []string{"a", "b"}) {
		t.Fatal("FAILED counted as terminal")
	}
	rows[1].Status = pb.JobStatus_PERMANENTLY_FAILED
	if !allTerminal(rows, []string{"a", "b"}) {
		t.Fatal("PERMANENTLY_FAILED not counted as terminal")
	}
	if allTerminal(rows, []string{"a", "b", "c"}) {
		t.Fatal("missing job counted as terminal")
	}
}

// The checks must fail on the shapes the worker-pause scenario could produce
// (two acks, an ack credited to a superseded attempt, a COMPLETED job without
// exactly one applied effect) and pass on the one it should produce once the
// fixes are in: two executions, one applied effect.
func TestChecksDetectDuplicates(t *testing.T) {
	w1 := &proc{role: "worker-1", log: "logs/worker-1.log"}
	w2 := &proc{role: "worker-2", log: "logs/worker-2.log"}
	h := &harness{
		cl:        &cluster{workers: []*proc{w1, w2}},
		workerIDs: map[*proc]string{w1: "aaaaaaaa", w2: "bbbbbbbb"},
		submitted: []string{"job-1", "job-2"},
	}
	base := func() *state {
		return &state{
			ref: []row{
				{ID: "job-1", Status: pb.JobStatus_COMPLETED, Attempt: 2},
				{ID: "job-2", Status: pb.JobStatus_COMPLETED, Attempt: 1},
			},
			records: []effects.Record{
				{JobID: "job-1", WorkerID: "aaaaaaaa", ExecutionID: "e1", Outcome: effects.OutcomeSuccess},
				{JobID: "job-2", WorkerID: "bbbbbbbb", ExecutionID: "e2", Outcome: effects.OutcomeSuccess},
			},
			applied: []effects.Applied{
				{JobID: "job-1", ExecutionID: "e1", WorkerID: "aaaaaaaa", Attempt: 2},
				{JobID: "job-2", ExecutionID: "e2", WorkerID: "bbbbbbbb", Attempt: 1},
			},
			acks: []ack{{jobID: "job-1", attempt: 2, worker: w1}, {jobID: "job-2", attempt: 1, worker: w2}},
		}
	}

	if r := h.checkAcks(base()); !r.pass {
		t.Fatalf("clean acks failed: %v", r.evidence)
	}
	if r := h.checkEffects(base()); !r.pass {
		t.Fatalf("clean effects failed: %v", r.evidence)
	}

	st := base()
	st.acks = append(st.acks, ack{jobID: "job-1", attempt: 2, worker: w2})
	if r := h.checkAcks(st); r.pass {
		t.Fatal("two acks for job-1 passed")
	}

	// The Phase 1 failure: one ack, but to the reclaimed attempt.
	st = base()
	st.acks[0].attempt = 1
	if r := h.checkAcks(st); r.pass {
		t.Fatal("an ack to superseded attempt 1 of job-1 (final attempt 2) passed")
	}

	// An ack line with no attempt cannot show it was fenced.
	st = base()
	st.acks[1].attempt = 0
	if r := h.checkAcks(st); r.pass {
		t.Fatal("an ack with no attempt passed")
	}

	// Ran twice, applied once: the outcome the fix is meant to produce.
	st = base()
	st.records = append(st.records, effects.Record{JobID: "job-1", WorkerID: "bbbbbbbb", ExecutionID: "e3", Outcome: effects.OutcomeSuccess})
	r := h.checkEffects(st)
	if !r.pass {
		t.Fatalf("two executions with one applied effect failed: %v", r.evidence)
	}
	if !strings.Contains(strings.Join(r.evidence, "\n"), "ran 2 times, applied once") {
		t.Fatalf("evidence does not report the rerun: %v", r.evidence)
	}

	st = base()
	st.applied = st.applied[1:] // job-1 COMPLETED with no applied effect
	if r := h.checkEffects(st); r.pass {
		t.Fatal("COMPLETED job with no applied effect passed")
	}

	st = base()
	st.applied = append(st.applied, effects.Applied{JobID: "job-1", ExecutionID: "e1", WorkerID: "aaaaaaaa", Attempt: 2})
	if r := h.checkEffects(st); r.pass {
		t.Fatal("COMPLETED job with two applied effects passed")
	}

	st = base()
	st.applied[0].ExecutionID = "ghost"
	if r := h.checkEffects(st); r.pass {
		t.Fatal("an effect applied by an execution with no record passed")
	}

	st = base()
	st.applied = append(st.applied, effects.Applied{JobID: "job-9", ExecutionID: "e2", WorkerID: "bbbbbbbb", Attempt: 1})
	if r := h.checkEffects(st); r.pass {
		t.Fatal("an applied effect for a job this run did not submit passed")
	}

	// Guarantee limit (b): a job that did not complete may still have applied
	// its effect. Reported, not failed.
	st = base()
	st.ref[0].Status = pb.JobStatus_PERMANENTLY_FAILED
	r = h.checkEffects(st)
	if !r.pass {
		t.Fatalf("an applied effect on a PERMANENTLY_FAILED job failed the check: %v", r.evidence)
	}
	if !strings.Contains(strings.Join(r.evidence, "\n"), "note: job job-1 is PERMANENTLY_FAILED") {
		t.Fatalf("the applied effect on a failed job was not reported: %v", r.evidence)
	}

	st = base()
	st.records = append(st.records, effects.Record{JobID: "job-1", WorkerID: "bbbbbbbb", ExecutionID: "e4", Outcome: effects.OutcomeFailure})
	if r := h.checkEffects(st); !r.pass {
		t.Fatalf("an extra failure record should not fail the check: %v", r.evidence)
	}

	st = base()
	st.appliedErr = os.ErrNotExist
	if r := h.checkEffects(st); r.pass {
		t.Fatal("an unreadable applied-effect store passed")
	}
}

// The executing line before a record line ties the execution to its attempt.
func TestRecordLineFollowsExecutingLine(t *testing.T) {
	m := executeRe.FindStringSubmatch("[ab12cd34] 2026/12/20 10:00:00 worker: executing job id=job-1 attempt=2 (simulated work for 4.9s)")
	if m == nil || m[1] != "job-1" || m[2] != "2" {
		t.Fatalf("executing match = %q", m)
	}
	m = recordRe.FindStringSubmatch("[ab12cd34] 2026/12/20 10:00:05 worker: side effect recorded job id=job-1 execution=e-77 outcome=success retries=0")
	if m == nil || m[1] != "job-1" || m[2] != "e-77" {
		t.Fatalf("record match = %q", m)
	}
}

// The ack pattern must pick up the attempt the worker logs, and still match
// (with attempt 0) a line that has none.
func TestAckLineCarriesAttempt(t *testing.T) {
	m := ackRe.FindStringSubmatch("[ab12cd34] 2026/12/20 10:00:00 worker: coordinator acknowledged completion id=job-1 attempt=2")
	if m == nil || m[1] != "job-1" || m[2] != "2" {
		t.Fatalf("match = %q, want id job-1 attempt 2", m)
	}
	m = ackRe.FindStringSubmatch("worker: coordinator acknowledged completion id=job-1")
	if m == nil || m[1] != "job-1" || m[2] != "" {
		t.Fatalf("match = %q, want id job-1 and no attempt", m)
	}
}

// Attempt and the idempotency key are replicated state, so a node holding a
// different value must count as diverged.
func TestEqualRowsComparesPhase2Columns(t *testing.T) {
	a := []row{{ID: "1", Status: pb.JobStatus_RUNNING, Attempt: 2}}
	b := []row{{ID: "1", Status: pb.JobStatus_RUNNING, Attempt: 1}}
	if equalRows(a, b) {
		t.Fatal("rows differing only in attempt compared equal")
	}
	c := []row{{ID: "1", Status: pb.JobStatus_RUNNING, Attempt: 2, Key: "k"}}
	if equalRows(a, c) {
		t.Fatal("rows differing only in idempotency key compared equal")
	}
}

func TestDiffRows(t *testing.T) {
	a := []row{{ID: "1", Status: pb.JobStatus_COMPLETED}, {ID: "2", Status: pb.JobStatus_COMPLETED}}
	b := []row{{ID: "1", Status: pb.JobStatus_COMPLETED}, {ID: "2", Status: pb.JobStatus_RUNNING}, {ID: "3"}}
	if d := diffRows(a, a); len(d) != 0 {
		t.Fatalf("identical tables differ: %v", d)
	}
	if d := diffRows(a, b); len(d) != 3 { // two lines for job 2, one for job 3
		t.Fatalf("diff = %v", d)
	}
}

// poison holds every worker that runs its job, so it needs one worker per
// rescue, and it gets a longer default deadline unless one is given.
func TestPoisonFlags(t *testing.T) {
	o, err := parseFlags([]string{"--scenario", "poison"})
	if err != nil {
		t.Fatalf("parseFlags: %v", err)
	}
	if o.deadline != poisonDefaultDeadline {
		t.Fatalf("default poison deadline = %s, want %s", o.deadline, poisonDefaultDeadline)
	}
	o, err = parseFlags([]string{"--scenario", "poison", "--deadline", "2m"})
	if err != nil || o.deadline != 2*time.Minute {
		t.Fatalf("explicit --deadline not kept: %s, %v", o.deadline, err)
	}
	if _, err := parseFlags([]string{"--scenario", "poison", "--workers", "2"}); err == nil {
		t.Fatal("poison with 2 workers was accepted")
	}
	if o, _ := parseFlags([]string{"--scenario", "worker-pause"}); o.deadline != 3*time.Minute {
		t.Fatalf("worker-pause deadline changed to %s", o.deadline)
	}
}

func TestEqualRowsComparesRescuesAndReason(t *testing.T) {
	a := []row{{ID: "1", Status: pb.JobStatus_PERMANENTLY_FAILED, Rescues: 3, Reason: "abandoned"}}
	b := []row{{ID: "1", Status: pb.JobStatus_PERMANENTLY_FAILED, Rescues: 2, Reason: "abandoned"}}
	c := []row{{ID: "1", Status: pb.JobStatus_PERMANENTLY_FAILED, Rescues: 3, Reason: "other"}}
	if equalRows(a, b) || equalRows(a, c) {
		t.Fatal("rows differing in rescues or reason compared equal")
	}
}
