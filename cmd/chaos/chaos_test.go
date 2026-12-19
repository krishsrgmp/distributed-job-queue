package main

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"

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

// The checks must fail on the exact shape the worker-pause scenario produces:
// two acks or two success records for one COMPLETED job.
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
			ref: []row{{ID: "job-1", Status: pb.JobStatus_COMPLETED}, {ID: "job-2", Status: pb.JobStatus_COMPLETED}},
			records: []effects.Record{
				{JobID: "job-1", WorkerID: "aaaaaaaa", Outcome: effects.OutcomeSuccess},
				{JobID: "job-2", WorkerID: "bbbbbbbb", Outcome: effects.OutcomeSuccess},
			},
			acks: []ack{{jobID: "job-1", worker: w1}, {jobID: "job-2", worker: w2}},
		}
	}

	if r := h.checkAcks(base()); !r.pass {
		t.Fatalf("clean acks failed: %v", r.evidence)
	}
	if r := h.checkEffects(base()); !r.pass {
		t.Fatalf("clean effects failed: %v", r.evidence)
	}

	st := base()
	st.acks = append(st.acks, ack{jobID: "job-1", worker: w2})
	if r := h.checkAcks(st); r.pass {
		t.Fatal("two acks for job-1 passed")
	}

	st = base()
	st.records = append(st.records, effects.Record{JobID: "job-1", WorkerID: "bbbbbbbb", Outcome: effects.OutcomeSuccess})
	if r := h.checkEffects(st); r.pass {
		t.Fatal("two success records for job-1 passed")
	}

	st = base()
	st.records = st.records[1:] // job-1 COMPLETED with no record
	if r := h.checkEffects(st); r.pass {
		t.Fatal("COMPLETED job with no success record passed")
	}

	st = base()
	st.records = append(st.records, effects.Record{JobID: "job-1", WorkerID: "bbbbbbbb", Outcome: effects.OutcomeFailure})
	if r := h.checkEffects(st); !r.pass {
		t.Fatalf("an extra failure record should not fail the check: %v", r.evidence)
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
