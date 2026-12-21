package fsm

import (
	"bytes"
	"fmt"
	"io"
	"testing"

	"job-queue/internal/queue"
	pb "job-queue/proto"
)

// poisonLog is a job that every worker dies on: it is dispatched and reclaimed
// by the watchdog MaxRescues times. A bystander job completes normally.
func poisonLog(t *testing.T) [][]byte {
	t.Helper()
	entries := [][]byte{
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_SUBMIT, NowUnix: base, Id: "poison", Payload: []byte("p")}),
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_SUBMIT, NowUnix: base, Id: "other", Payload: []byte("o")}),
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_POLL, NowUnix: base}), // poison, attempt 1
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_POLL, NowUnix: base}), // other, attempt 1
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_COMPLETE, NowUnix: base, Id: "other", Attempt: 1}),
	}
	for i := 0; i < queue.MaxRescues; i++ {
		now := base + int64(15*(i+1))
		entries = append(entries,
			cmd(t, &pb.Command{Type: pb.CommandType_CMD_REQUEUE_STALE, NowUnix: now, Ids: []string{"poison"}}),
			cmd(t, &pb.Command{Type: pb.CommandType_CMD_POLL, NowUnix: now}),
		)
	}
	return entries
}

// N rescues end PERMANENTLY_FAILED, with the reason, and every replica ends in
// the same state: queue, database and snapshot bytes.
func TestPoisonPillEndsPermanentlyFailedIdenticallyOnEveryReplica(t *testing.T) {
	entries := poisonLog(t)
	f1, db1 := newFSM(t)
	f2, db2 := newFSM(t)
	results := applyAll(f1, entries)
	applyAll(f2, entries)

	// Entries 5, 7, 9 are the rescues; 6 and 8 the redispatches; 10 the poll
	// after the job failed, which finds nothing.
	for i, idx := range []int{5, 7, 9} {
		res, ok := results[idx].(*RequeueResult)
		if !ok {
			t.Fatalf("rescue %d returned %T, want *RequeueResult", i+1, results[idx])
		}
		last := i+1 == queue.MaxRescues
		if last && (len(res.Failed) != 1 || len(res.Requeued) != 0) {
			t.Fatalf("rescue %d = %+v, want the job failed", i+1, res)
		}
		if !last && (len(res.Requeued) != 1 || len(res.Failed) != 0) {
			t.Fatalf("rescue %d = %+v, want the job requeued", i+1, res)
		}
	}
	if err, ok := results[10].(error); !ok || err != queue.ErrNoJobAvailable {
		t.Fatalf("poll after the cap returned %v, want ErrNoJobAvailable", results[10])
	}

	want := []string{
		`other status=2 retry=0 run_after=0 attempt=1 key= rescues=0 reason=""`,
		fmt.Sprintf(`poison status=4 retry=0 run_after=%d attempt=3 key= rescues=3 reason="abandoned: rescued 3 times with no heartbeat (last attempt 3)"`, base+30),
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

// The rescue counter is replicated state: a node that catches up from a
// snapshot taken after two rescues must fail the job on the third, exactly as
// the node that took the snapshot would.
func TestRescueCountSurvivesSnapshotRestore(t *testing.T) {
	entries := poisonLog(t)
	twoRescuesIn := len(entries) - 2 // stop before the last rescue
	source, _ := newFSM(t)
	applyAll(source, entries[:twoRescuesIn])

	if job, _ := source.q.Get("poison"); job.Status != pb.JobStatus_RUNNING || job.RescueCount != 2 {
		t.Fatalf("test setup: poison = status %v rescues %d, want RUNNING after 2 rescues", job.Status, job.RescueCount)
	}

	target, _ := newFSM(t)
	if err := target.Restore(io.NopCloser(bytes.NewReader(snapshotBytes(t, source)))); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	results := applyAll(target, entries[twoRescuesIn:])
	if res, ok := results[0].(*RequeueResult); !ok || len(res.Failed) != 1 {
		t.Fatalf("third rescue on the restored node = %v, want the job failed", results[0])
	}
}

// Failures and rescues are counted separately, and each is persisted.
func TestFailuresAndRescuesAreCountedSeparately(t *testing.T) {
	f, dbPath := newFSM(t)
	applyAll(f, [][]byte{
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_SUBMIT, NowUnix: base, Id: "job", Payload: []byte("p")}),
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_POLL, NowUnix: base}),                                             // attempt 1
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_FAIL, NowUnix: base, Id: "job", Attempt: 1, Reason: "bad input"}), // retry 1
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_POLL, NowUnix: base + 10}),                                        // attempt 2
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_REQUEUE_STALE, NowUnix: base + 20, Ids: []string{"job"}}),         // rescue 1
	})

	want := fmt.Sprintf(`job status=0 retry=1 run_after=%d attempt=2 key= rescues=1 reason="bad input"`, base+20)
	if rows := dumpDB(t, dbPath); len(rows) != 1 || rows[0] != want {
		t.Fatalf("database = %v, want [%s]", rows, want)
	}
}
