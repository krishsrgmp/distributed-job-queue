package fsm

import (
	"bytes"
	"errors"
	"io"
	"path/filepath"
	"testing"

	"job-queue/internal/queue"
	"job-queue/internal/store"
	pb "job-queue/proto"
)

// submitCmd is a CMD_SUBMIT entry as the leader would encode it: a fresh id
// every time, even for a retry of the same logical job.
func submitCmd(t *testing.T, id, key, payload string) []byte {
	t.Helper()
	return cmd(t, &pb.Command{Type: pb.CommandType_CMD_SUBMIT, NowUnix: base, Id: id, Payload: []byte(payload), IdempotencyKey: key})
}

func wantSubmit(t *testing.T, got any, id string, dedup bool) {
	t.Helper()
	res, ok := got.(*SubmitResult)
	if !ok {
		t.Fatalf("submit returned %T (%v), want *SubmitResult", got, got)
	}
	if res.Job.Id != id || res.Deduplicated != dedup {
		t.Fatalf("submit resolved to job %s deduplicated=%t, want %s deduplicated=%t", res.Job.Id, res.Deduplicated, id, dedup)
	}
}

// Same key twice gives one job, on every replica, in memory and on disk. A
// reuse with a different payload is refused and creates nothing.
func TestSubmitDedupSameKeyGivesOneJobOnEveryReplica(t *testing.T) {
	entries := [][]byte{
		submitCmd(t, "job-a", "key-1", "p"),         // creates job-a
		submitCmd(t, "job-b", "key-1", "p"),         // retry: resolves to job-a
		submitCmd(t, "job-c", "key-1", "different"), // misuse: refused
		submitCmd(t, "job-d", "", "p"),              // no key: always a new job
	}
	f1, db1 := newFSM(t)
	f2, db2 := newFSM(t)
	results := applyAll(f1, entries)
	applyAll(f2, entries)

	wantSubmit(t, results[0], "job-a", false)
	wantSubmit(t, results[1], "job-a", true)
	if err, ok := results[2].(error); !ok || !errors.Is(err, queue.ErrIdempotencyConflict) {
		t.Fatalf("conflicting submit returned %v, want ErrIdempotencyConflict", results[2])
	}
	wantSubmit(t, results[3], "job-d", false)

	want := []string{
		`job-a status=0 retry=0 run_after=0 attempt=0 key=key-1 rescues=0 reason=""`,
		`job-d status=0 retry=0 run_after=0 attempt=0 key= rescues=0 reason=""`,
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

// The failover case: the first submit committed, the leader died before
// answering, and the client retries against a node that caught up from a
// snapshot. That node must still know the key.
func TestSubmitDedupSurvivesSnapshotRestore(t *testing.T) {
	source, _ := newFSM(t)
	applyAll(source, [][]byte{submitCmd(t, "job-a", "key-1", "p")})

	target, targetDB := newFSM(t)
	if err := target.Restore(io.NopCloser(bytes.NewReader(snapshotBytes(t, source)))); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	results := applyAll(target, [][]byte{submitCmd(t, "job-b", "key-1", "p")})
	wantSubmit(t, results[0], "job-a", true)

	if rows := dumpDB(t, targetDB); len(rows) != 1 || rows[0] != `job-a status=0 retry=0 run_after=0 attempt=0 key=key-1 rescues=0 reason=""` {
		t.Fatalf("restored database = %v, want only job-a with its key", rows)
	}
}

// A restarting node replays the log against the database it already has. The
// retry must resolve to the original job again, and no second row may appear.
func TestSubmitDedupSurvivesReplayAgainstExistingDatabase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "jobs.db")
	entries := [][]byte{
		submitCmd(t, "job-a", "key-1", "p"),
		submitCmd(t, "job-b", "key-1", "p"),
	}
	openAt := func() *FSM {
		st, err := store.Open(path)
		if err != nil {
			t.Fatalf("store.Open: %v", err)
		}
		t.Cleanup(func() { st.Close() })
		return New(queue.New(), st)
	}

	first := openAt()
	applyAll(first, entries)
	before := dumpDB(t, path)

	replayed := openAt()
	results := applyAll(replayed, entries)
	wantSubmit(t, results[1], "job-a", true)

	if diff := diffLines(before, dumpDB(t, path)); diff != "" {
		t.Fatalf("replay changed the database:\n%s", diff)
	}
	if len(before) != 1 {
		t.Fatalf("database holds %d rows, want 1: %v", len(before), before)
	}
	if diff := diffLines(dumpQueue(t, first), dumpQueue(t, replayed)); diff != "" {
		t.Fatalf("replayed queue differs from the original:\n%s", diff)
	}
}

// The encoder generates a fresh id per call even with the same key, which is
// exactly why the handler must answer with Apply's id.
func TestRetriedSubmitIsEncodedWithAFreshIdButTheSameKey(t *testing.T) {
	f, _ := newFSM(t)
	var ids []string
	var results []any
	for i := 0; i < 2; i++ {
		data, id, err := EncodeSubmit([]byte("p"), 0, "key-1")
		if err != nil {
			t.Fatalf("EncodeSubmit: %v", err)
		}
		ids = append(ids, id)
		results = append(results, applyAll(f, [][]byte{data})[0])
	}
	if ids[0] == ids[1] {
		t.Fatal("test setup: encoder reused an id")
	}
	wantSubmit(t, results[1], ids[0], true)
	if jobs, _ := f.q.Export(); len(jobs) != 1 {
		t.Fatalf("queue holds %d jobs, want 1", len(jobs))
	}
}
