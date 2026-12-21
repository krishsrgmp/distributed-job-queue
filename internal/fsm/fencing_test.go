package fsm

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"testing"

	"job-queue/internal/queue"
	pb "job-queue/proto"
)

// phase1Log is the worker-pause timeline from FINDINGS.md as Raft entries.
// worker-1 gets attempt 1 and is paused; the watchdog reclaims the job;
// worker-3 gets attempt 2; worker-1 wakes and reports first (a failure, then a
// completion, both stale); worker-3 then completes. A bystander job makes sure
// the fencing doesn't reach past the job it is about.
func phase1Log(t *testing.T) [][]byte {
	t.Helper()
	return [][]byte{
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_SUBMIT, NowUnix: base, Id: "job", Payload: []byte("p")}),
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_SUBMIT, NowUnix: base, Id: "other", Payload: []byte("o")}),
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_POLL, NowUnix: base}),                                                   // 2: job → attempt 1 (worker-1)
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_POLL, NowUnix: base}),                                                   // 3: other → attempt 1
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_REQUEUE_STALE, NowUnix: base + 17, Ids: []string{"job"}}),               // 4: watchdog reclaims job
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_POLL, NowUnix: base + 51}),                                              // 5: job → attempt 2 (worker-3)
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_FAIL, NowUnix: base + 51, Id: "job", Attempt: 1, Reason: "stale fail"}), // 6: rejected
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_COMPLETE, NowUnix: base + 51, Id: "job", Attempt: 1}),                   // 7: rejected
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_COMPLETE, NowUnix: base + 57, Id: "job", Attempt: 2}),                   // 8: accepted
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_COMPLETE, NowUnix: base + 57, Id: "other", Attempt: 1}),                 // 9: accepted
	}
}

// Every replica must reject the stale reports and accept the current one, and
// end in byte-identical state: queue, database and snapshot.
func TestPhase1TimelineIsFencedIdenticallyOnEveryReplica(t *testing.T) {
	entries := phase1Log(t)
	f1, db1 := newFSM(t)
	f2, db2 := newFSM(t)
	results := applyAll(f1, entries)
	applyAll(f2, entries)

	if job, ok := results[5].(*pb.Job); !ok || job.Id != "job" || job.Attempt != 2 {
		t.Fatalf("re-dispatch returned %v, want job on attempt 2", results[5])
	}
	for _, i := range []int{6, 7} {
		if err, ok := results[i].(error); !ok || !errors.Is(err, queue.ErrStaleAttempt) {
			t.Fatalf("entry %d (stale report) returned %v, want ErrStaleAttempt", i, results[i])
		}
	}
	if job, ok := results[8].(*pb.Job); !ok || job.Status != pb.JobStatus_COMPLETED || job.Attempt != 2 {
		t.Fatalf("current completion returned %v, want COMPLETED on attempt 2", results[8])
	}

	// The stale failure must not have burned a retry or moved the backoff.
	want := []string{
		fmt.Sprintf(`job status=2 retry=0 run_after=%d attempt=2 key= rescues=1 reason=""`, base+17),
		`other status=2 retry=0 run_after=0 attempt=1 key= rescues=0 reason=""`,
	}
	if diff := diffLines(want, dumpDB(t, db1)); diff != "" {
		t.Fatalf("replica 1 database:\n%s", diff)
	}

	if diff := diffLines(dumpQueue(t, f1), dumpQueue(t, f2)); diff != "" {
		t.Fatalf("in-memory state diverged between replicas:\n%s", diff)
	}
	if diff := diffLines(dumpDB(t, db1), dumpDB(t, db2)); diff != "" {
		t.Fatalf("database contents diverged between replicas:\n%s", diff)
	}
	if !bytes.Equal(snapshotBytes(t, f1), snapshotBytes(t, f2)) {
		t.Fatal("snapshot bytes differ between replicas holding identical state")
	}
}

// A node that catches up from a snapshot (a new leader, or a restarted
// follower) must hold the same token, or a stale worker could slip through it
// after failover. The database rewritten by Restore must carry it too.
func TestRestoredFSMStillFencesStaleAttempts(t *testing.T) {
	entries := phase1Log(t)[:6] // up to and including the re-dispatch on attempt 2
	source, _ := newFSM(t)
	applyAll(source, entries)

	target, targetDB := newFSM(t)
	if err := target.Restore(io.NopCloser(bytes.NewReader(snapshotBytes(t, source)))); err != nil {
		t.Fatalf("Restore: %v", err)
	}

	rows := dumpDB(t, targetDB)
	if len(rows) != 2 || rows[0] != fmt.Sprintf(`job status=1 retry=0 run_after=%d attempt=2 key= rescues=1 reason=""`, base+17) {
		t.Fatalf("restored database = %v, want job RUNNING on attempt 2", rows)
	}

	results := applyAll(target, [][]byte{
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_COMPLETE, NowUnix: base + 51, Id: "job", Attempt: 1}),
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_COMPLETE, NowUnix: base + 57, Id: "job", Attempt: 2}),
	})
	if err, ok := results[0].(error); !ok || !errors.Is(err, queue.ErrStaleAttempt) {
		t.Fatalf("restored FSM accepted the stale attempt: %v", results[0])
	}
	if job, ok := results[1].(*pb.Job); !ok || job.Status != pb.JobStatus_COMPLETED {
		t.Fatalf("restored FSM rejected the current attempt: %v", results[1])
	}
}
