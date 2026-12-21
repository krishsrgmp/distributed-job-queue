package fsm

import (
	"bytes"
	"database/sql"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"google.golang.org/protobuf/proto"

	_ "modernc.org/sqlite"

	"job-queue/internal/queue"
	"job-queue/internal/store"
	pb "job-queue/proto"
)

const base = 1_700_000_000

// newFSM builds an FSM over its own queue and its own SQLite file, mirroring
// how each coordinator node owns a separate database.
func newFSM(t *testing.T) (*FSM, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "jobs.db")
	st, err := store.Open(path)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { st.Close() })
	return New(queue.New(), st), path
}

// cmd marshals a command with an explicit timestamp. Tests build the log
// directly rather than going through the Encode* helpers, because the log is
// the shared input to every replica — the encoders run once, on the leader.
func cmd(t *testing.T, c *pb.Command) []byte {
	t.Helper()
	data, err := proto.Marshal(c)
	if err != nil {
		t.Fatalf("marshal command: %v", err)
	}
	return data
}

// applyAll feeds a command log to an FSM the way Raft would, with increasing
// indices, and returns each Apply's result.
func applyAll(f *FSM, entries [][]byte) []any {
	results := make([]any, 0, len(entries))
	for i, data := range entries {
		results = append(results, f.Apply(&raft.Log{Index: uint64(i + 1), Data: data}))
	}
	return results
}

// dumpDB reads the SQLite file directly rather than through store, so the
// assertion is about what actually landed on disk.
func dumpDB(t *testing.T, path string) []string {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+path+"?mode=ro&_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer db.Close()

	rows, err := db.Query(`SELECT id, status, retry_count, run_after, attempt, idempotency_key,
		rescue_count, failure_reason FROM jobs ORDER BY id`)
	if err != nil {
		t.Fatalf("query %s: %v", path, err)
	}
	defer rows.Close()

	var out []string
	for rows.Next() {
		var (
			id, key, reason                           string
			status, retry, runAfter, attempt, rescues int64
		)
		if err := rows.Scan(&id, &status, &retry, &runAfter, &attempt, &key, &rescues, &reason); err != nil {
			t.Fatalf("scan: %v", err)
		}
		out = append(out, fmt.Sprintf("%s status=%d retry=%d run_after=%d attempt=%d key=%s rescues=%d reason=%q",
			id, status, retry, runAfter, attempt, key, rescues, reason))
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows: %v", err)
	}
	return out
}

// dbLine renders an in-memory job the way dumpDB renders its row, so the two
// can be compared line by line.
func dbLine(j *pb.Job) string {
	return fmt.Sprintf("%s status=%d retry=%d run_after=%d attempt=%d key=%s rescues=%d reason=%q",
		j.Id, int32(j.Status), j.RetryCount, j.RunAfter, j.Attempt, j.IdempotencyKey, j.RescueCount, j.FailureReason)
}

func dumpQueue(t *testing.T, f *FSM) []string {
	t.Helper()
	jobs, order := f.q.Export()
	out := make([]string, 0, len(jobs)+1)
	for _, j := range jobs {
		out = append(out, fmt.Sprintf("%s status=%v retry=%d run_after=%d attempt=%d key=%s rescues=%d reason=%q payload=%s",
			j.Id, j.Status, j.RetryCount, j.RunAfter, j.Attempt, j.IdempotencyKey, j.RescueCount, j.FailureReason, j.Payload))
	}
	out = append(out, "order="+strings.Join(order, ","))
	return out
}

// mixedLog exercises every command type, including cases that fail
// deterministically (polling an empty queue, requeueing a job that moved on).
func mixedLog(t *testing.T) [][]byte {
	t.Helper()
	return [][]byte{
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_SUBMIT, NowUnix: base, Id: "job-a", Payload: []byte("a")}),
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_SUBMIT, NowUnix: base, Id: "job-b", Payload: []byte("b"), RunAfter: base + 100}),
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_SUBMIT, NowUnix: base, Id: "job-c", Payload: []byte("c")}),

		cmd(t, &pb.Command{Type: pb.CommandType_CMD_POLL, NowUnix: base}),                                          // → job-a
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_FAIL, NowUnix: base, Id: "job-a", Attempt: 1, Reason: "boom"}), // retry 1, backoff to base+2
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_POLL, NowUnix: base}),                                          // → job-c
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_COMPLETE, NowUnix: base, Id: "job-c", Attempt: 1}),
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_POLL, NowUnix: base}),     // → nothing eligible
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_POLL, NowUnix: base + 5}), // → job-a again
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_REQUEUE_STALE, NowUnix: base + 6, Ids: []string{"job-a", "job-c"}}),
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_POLL, NowUnix: base + 200}), // → job-a or job-b
	}
}

// The property the whole design rests on: same log in, same state out, both in
// memory and on disk. If this fails, replicas silently diverge.
func TestReplicasConvergeOnIdenticalLog(t *testing.T) {
	entries := mixedLog(t)

	f1, db1 := newFSM(t)
	f2, db2 := newFSM(t)

	applyAll(f1, entries)
	// Apply to the second replica at a different wall-clock moment, which is
	// what a real follower does — it must not change the outcome.
	time.Sleep(1100 * time.Millisecond)
	applyAll(f2, entries)

	q1, q2 := dumpQueue(t, f1), dumpQueue(t, f2)
	if diff := diffLines(q1, q2); diff != "" {
		t.Fatalf("in-memory state diverged between replicas:\n%s", diff)
	}

	d1, d2 := dumpDB(t, db1), dumpDB(t, db2)
	if diff := diffLines(d1, d2); diff != "" {
		t.Fatalf("database contents diverged between replicas:\n%s", diff)
	}

	if len(d1) != 3 {
		t.Fatalf("expected 3 rows on disk, got %d: %v", len(d1), d1)
	}
}

// Every replica's database must also match its own FSM — that is the invariant
// justifying the synchronous write inside Apply.
func TestDatabaseMatchesFSMAfterApply(t *testing.T) {
	f, dbPath := newFSM(t)
	applyAll(f, mixedLog(t))

	jobs, _ := f.q.Export()
	want := make([]string, 0, len(jobs))
	for _, j := range jobs {
		want = append(want, dbLine(j))
	}

	if diff := diffLines(want, dumpDB(t, dbPath)); diff != "" {
		t.Fatalf("database does not match FSM:\n%s", diff)
	}
}

// Apply must take its time from the command, never from the machine. Applying
// the same fail command at two different wall-clock moments must produce the
// same backoff deadline.
func TestApplyNeverReadsTheLocalClock(t *testing.T) {
	entries := [][]byte{
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_SUBMIT, NowUnix: base, Id: "job-a", Payload: []byte("a")}),
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_POLL, NowUnix: base}),
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_FAIL, NowUnix: base, Id: "job-a", Attempt: 1, Reason: "boom"}),
	}

	f1, _ := newFSM(t)
	applyAll(f1, entries)

	time.Sleep(1100 * time.Millisecond)

	f2, _ := newFSM(t)
	applyAll(f2, entries)

	j1, _ := f1.q.Get("job-a")
	j2, _ := f2.q.Get("job-a")

	if j1.RunAfter != j2.RunAfter {
		t.Fatalf("run_after diverged with wall-clock skew: %d vs %d — Apply read the local clock", j1.RunAfter, j2.RunAfter)
	}
	if want := int64(base + 2); j1.RunAfter != want {
		t.Fatalf("run_after = %d, want %d (command's now + 2^1)", j1.RunAfter, want)
	}
}

// Snapshots are compared byte-for-byte by nothing in Raft, but identical bytes
// from identical state is the cheapest possible check that Export is stable
// (map iteration order does not leak in).
func TestSnapshotBytesAreStableAcrossReplicas(t *testing.T) {
	entries := mixedLog(t)
	f1, _ := newFSM(t)
	f2, _ := newFSM(t)
	applyAll(f1, entries)
	applyAll(f2, entries)

	b1, b2 := snapshotBytes(t, f1), snapshotBytes(t, f2)
	if !bytes.Equal(b1, b2) {
		t.Fatalf("snapshot bytes differ between replicas holding identical state\n %x\n %x", b1, b2)
	}
}

// Restore must drag the database along with it. A node restoring a snapshot
// jumps to a different point in history; rows it holds that the snapshot does
// not must disappear.
func TestRestoreRebuildsQueueAndDatabase(t *testing.T) {
	source, _ := newFSM(t)
	applyAll(source, mixedLog(t))
	snap := snapshotBytes(t, source)

	// The target starts with unrelated state that must not survive.
	target, targetDB := newFSM(t)
	applyAll(target, [][]byte{
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_SUBMIT, NowUnix: base, Id: "stale-1", Payload: []byte("x")}),
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_SUBMIT, NowUnix: base, Id: "stale-2", Payload: []byte("y")}),
	})

	if err := target.Restore(io.NopCloser(bytes.NewReader(snap))); err != nil {
		t.Fatalf("Restore: %v", err)
	}

	if diff := diffLines(dumpQueue(t, source), dumpQueue(t, target)); diff != "" {
		t.Fatalf("queue not restored faithfully:\n%s", diff)
	}

	for _, row := range dumpDB(t, targetDB) {
		if strings.HasPrefix(row, "stale-") {
			t.Fatalf("pre-restore row survived in the database: %q", row)
		}
	}

	// And the restored database must match the restored FSM.
	jobs, _ := target.q.Export()
	want := make([]string, 0, len(jobs))
	for _, j := range jobs {
		want = append(want, dbLine(j))
	}
	if diff := diffLines(want, dumpDB(t, targetDB)); diff != "" {
		t.Fatalf("restored database does not match restored FSM:\n%s", diff)
	}
}

// hashicorp/raft does not persist lastApplied, so a restarting node replays
// every committed entry after its last snapshot against a database that still
// holds the previous run's rows. Replay must converge: same log, same file, and
// the FSM and database agree again at the end.
func TestReplayAgainstAnExistingDatabaseConverges(t *testing.T) {
	path := filepath.Join(t.TempDir(), "jobs.db")
	entries := mixedLog(t)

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

	// Restart: fresh queue, same file on disk, whole log replayed.
	replayed := openAt()
	applyAll(replayed, entries)

	jobs, _ := replayed.q.Export()
	want := make([]string, 0, len(jobs))
	for _, j := range jobs {
		want = append(want, dbLine(j))
	}
	if diff := diffLines(want, dumpDB(t, path)); diff != "" {
		t.Fatalf("database and FSM disagree after replay:\n%s", diff)
	}
	if diff := diffLines(before, dumpDB(t, path)); diff != "" {
		t.Fatalf("replay produced different rows than the original run:\n%s", diff)
	}
	if diff := diffLines(dumpQueue(t, first), dumpQueue(t, replayed)); diff != "" {
		t.Fatalf("replayed queue differs from the original:\n%s", diff)
	}
}

// Regression: the old coordinator persisted &pb.Job{Id, Status: COMPLETED},
// zeroing retry_count and run_after on disk. Routing through the FSM reads the
// real job back first.
func TestCompletePersistsRealJobNotZeroValue(t *testing.T) {
	f, dbPath := newFSM(t)
	applyAll(f, [][]byte{
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_SUBMIT, NowUnix: base, Id: "job-a", Payload: []byte("a")}),
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_POLL, NowUnix: base}),
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_FAIL, NowUnix: base, Id: "job-a", Attempt: 1, Reason: "boom"}), // retry_count → 1
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_POLL, NowUnix: base + 10}),
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_COMPLETE, NowUnix: base + 10, Id: "job-a", Attempt: 2}),
	})

	rows := dumpDB(t, dbPath)
	if len(rows) != 1 {
		t.Fatalf("expected 1 row, got %v", rows)
	}
	if !strings.Contains(rows[0], "retry=1") {
		t.Fatalf("completion clobbered retry_count on disk: %q", rows[0])
	}
	if !strings.Contains(rows[0], fmt.Sprintf("status=%d", int32(pb.JobStatus_COMPLETED))) {
		t.Fatalf("row not COMPLETED: %q", rows[0])
	}
}

// A database that will not accept writes must take the node down rather than
// letting memory and disk drift apart.
func TestPersistFailureRetriesThenFatals(t *testing.T) {
	path := filepath.Join(t.TempDir(), "jobs.db")
	st, err := store.Open(path)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}

	var fatal string
	f := New(queue.New(), st)
	f.fatalf = func(format string, v ...any) { fatal = fmt.Sprintf(format, v...) }

	// Break the database out from under the FSM.
	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	start := time.Now()
	f.Apply(&raft.Log{Index: 1, Data: cmd(t, &pb.Command{
		Type: pb.CommandType_CMD_SUBMIT, NowUnix: base, Id: "job-a", Payload: []byte("a"),
	})})
	elapsed := time.Since(start)

	if fatal == "" {
		t.Fatal("persist failure did not trigger the fatal path")
	}
	if !strings.Contains(fatal, fmt.Sprintf("%d attempts", persistAttempts)) {
		t.Fatalf("fatal message does not mention the retry count: %q", fatal)
	}
	// Backoff is cumulative across attempts; make sure it actually retried
	// rather than giving up on the first error.
	if minWait := persistBackoff * 3; elapsed < minWait {
		t.Fatalf("gave up after %v, too fast to have retried %d times", elapsed, persistAttempts)
	}
}

// Malformed and unknown entries are skipped, not applied — and skipping is
// deterministic, so replicas stay consistent.
func TestUndecodableAndUnknownEntriesAreSkipped(t *testing.T) {
	f, dbPath := newFSM(t)

	if got := f.Apply(&raft.Log{Index: 1, Data: []byte{0xff, 0xff, 0xff}}); got == nil {
		t.Fatal("undecodable entry returned nil, want an error")
	}
	if _, ok := f.Apply(&raft.Log{Index: 2, Data: cmd(t, &pb.Command{
		Type: pb.CommandType(99), NowUnix: base,
	})}).(error); !ok {
		t.Fatal("unknown command type did not return an error")
	}

	if rows := dumpDB(t, dbPath); len(rows) != 0 {
		t.Fatalf("bad entries touched the database: %v", rows)
	}
}

// A job can be completed between the leader's stale scan and the entry being
// applied. Requeue skips it instead of failing the whole batch.
func TestRequeueStaleSkipsJobsThatAlreadyMoved(t *testing.T) {
	f, _ := newFSM(t)
	results := applyAll(f, [][]byte{
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_SUBMIT, NowUnix: base, Id: "job-a", Payload: []byte("a")}),
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_SUBMIT, NowUnix: base, Id: "job-b", Payload: []byte("b")}),
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_POLL, NowUnix: base}), // job-a → RUNNING
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_POLL, NowUnix: base}), // job-b → RUNNING
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_COMPLETE, NowUnix: base, Id: "job-b", Attempt: 1}),
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_REQUEUE_STALE, NowUnix: base + 20,
			Ids: []string{"job-a", "job-b", "job-missing"}}),
	})

	res, ok := results[len(results)-1].(*RequeueResult)
	if !ok {
		t.Fatalf("requeue returned %T, want *RequeueResult", results[len(results)-1])
	}
	if len(res.Requeued) != 1 || res.Requeued[0] != "job-a" || len(res.Failed) != 0 {
		t.Fatalf("requeue result = %+v, want only job-a requeued", res)
	}

	b, _ := f.q.Get("job-b")
	if b.Status != pb.JobStatus_COMPLETED {
		t.Fatalf("job-b status = %v, want COMPLETED (requeue must not resurrect it)", b.Status)
	}
	a, _ := f.q.Get("job-a")
	if a.Status != pb.JobStatus_PENDING || a.RetryCount != 0 {
		t.Fatalf("job-a = status:%v retry:%d, want PENDING with retry 0", a.Status, a.RetryCount)
	}
}

// Apply's return value is what the leader hands back to the worker.
func TestApplyReturnsResultsTheLeaderNeeds(t *testing.T) {
	f, _ := newFSM(t)
	results := applyAll(f, [][]byte{
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_SUBMIT, NowUnix: base, Id: "job-a", Payload: []byte("a")}),
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_POLL, NowUnix: base}),
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_POLL, NowUnix: base}),
		cmd(t, &pb.Command{Type: pb.CommandType_CMD_COMPLETE, NowUnix: base, Id: "nope"}),
	})

	if job, ok := results[1].(*pb.Job); !ok || job.Id != "job-a" {
		t.Fatalf("poll returned %v, want the dispatched job", results[1])
	}
	if err, ok := results[2].(error); !ok || err != queue.ErrNoJobAvailable {
		t.Fatalf("empty poll returned %v, want ErrNoJobAvailable", results[2])
	}
	if err, ok := results[3].(error); !ok || err != queue.ErrJobNotFound {
		t.Fatalf("completing an unknown job returned %v, want ErrJobNotFound", results[3])
	}

	// The polled job must be a copy — mutating it must not corrupt the FSM.
	results[1].(*pb.Job).Status = pb.JobStatus_PERMANENTLY_FAILED
	cur, _ := f.q.Get("job-a")
	if cur.Status != pb.JobStatus_RUNNING {
		t.Fatalf("Apply handed out a pointer into queue state: status now %v", cur.Status)
	}
}

func TestEncodersStampIdAndClock(t *testing.T) {
	data, id, err := EncodeSubmit([]byte("p"), 42, "key-1")
	if err != nil {
		t.Fatalf("EncodeSubmit: %v", err)
	}
	var c pb.Command
	if err := proto.Unmarshal(data, &c); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if c.Id != id {
		t.Fatalf("returned id %q does not match encoded id %q", id, c.Id)
	}
	if c.Id == "" {
		t.Fatal("EncodeSubmit did not generate an id")
	}
	if c.NowUnix == 0 {
		t.Fatal("EncodeSubmit left now_unix zero — every delayed job would become eligible")
	}
	if c.RunAfter != 42 || string(c.Payload) != "p" || c.IdempotencyKey != "key-1" || c.Type != pb.CommandType_CMD_SUBMIT {
		t.Fatalf("unexpected command: %v", &c)
	}

	// Two submits must never collide.
	_, id2, err := EncodeSubmit([]byte("p"), 0, "")
	if err != nil {
		t.Fatalf("EncodeSubmit: %v", err)
	}
	if id == id2 {
		t.Fatalf("EncodeSubmit generated a duplicate id %q", id)
	}

	for name, encode := range map[string]func() ([]byte, error){
		"poll":     EncodePoll,
		"complete": func() ([]byte, error) { return EncodeComplete("x", 1) },
		"fail":     func() ([]byte, error) { return EncodeFail("x", 1, "r") },
		"requeue":  func() ([]byte, error) { return EncodeRequeueStale([]string{"x"}) },
	} {
		data, err := encode()
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		var c pb.Command
		if err := proto.Unmarshal(data, &c); err != nil {
			t.Fatalf("%s unmarshal: %v", name, err)
		}
		if c.NowUnix == 0 {
			t.Fatalf("%s left now_unix zero", name)
		}
	}
}

func snapshotBytes(t *testing.T, f *FSM) []byte {
	t.Helper()
	snap, err := f.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	sink := &memSink{}
	if err := snap.Persist(sink); err != nil {
		t.Fatalf("Persist: %v", err)
	}
	snap.Release()
	return sink.Bytes()
}

// memSink is a raft.SnapshotSink that keeps the bytes in memory.
type memSink struct {
	bytes.Buffer
	cancelled bool
}

func (s *memSink) Close() error  { return nil }
func (s *memSink) ID() string    { return "test-snapshot" }
func (s *memSink) Cancel() error { s.cancelled = true; return nil }

func diffLines(want, got []string) string {
	if len(want) == len(got) {
		same := true
		for i := range want {
			if want[i] != got[i] {
				same = false
				break
			}
		}
		if same {
			return ""
		}
	}
	var b strings.Builder
	fmt.Fprintf(&b, "  A (%d lines):\n", len(want))
	for _, l := range want {
		fmt.Fprintf(&b, "    %s\n", l)
	}
	fmt.Fprintf(&b, "  B (%d lines):\n", len(got))
	for _, l := range got {
		fmt.Fprintf(&b, "    %s\n", l)
	}
	return b.String()
}
