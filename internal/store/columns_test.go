package store

import (
	"database/sql"
	"path/filepath"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "job-queue/proto"
)

// The fencing token is replicated state, so every write path must carry it:
// Save, UpdateStatus and ReplaceAll, read back through both GetByID and
// GetUnfinished.
func TestAttemptRoundTripsThroughEveryWritePath(t *testing.T) {
	st := openTemp(t)

	job := &pb.Job{Id: "a", Payload: []byte("p"), Status: pb.JobStatus_RUNNING, Attempt: 1}
	if err := st.Save(job); err != nil {
		t.Fatalf("Save: %v", err)
	}
	if got, _ := st.GetByID("a"); got.Attempt != 1 {
		t.Fatalf("after Save: attempt = %d, want 1", got.Attempt)
	}

	job.Attempt = 2
	if err := st.UpdateStatus(job); err != nil {
		t.Fatalf("UpdateStatus: %v", err)
	}
	if got, _ := st.GetByID("a"); got.Attempt != 2 {
		t.Fatalf("after UpdateStatus: attempt = %d, want 2", got.Attempt)
	}

	snapshot := []*pb.Job{
		{Id: "a", Payload: []byte("p"), Status: pb.JobStatus_RUNNING, Attempt: 3},
		{Id: "b", Payload: []byte("q"), Status: pb.JobStatus_PENDING, Attempt: 5, RetryCount: 1, RunAfter: 9},
	}
	if err := st.ReplaceAll(snapshot); err != nil {
		t.Fatalf("ReplaceAll: %v", err)
	}
	got, err := st.GetUnfinished()
	if err != nil {
		t.Fatalf("GetUnfinished: %v", err)
	}
	if len(got) != len(snapshot) {
		t.Fatalf("GetUnfinished returned %d rows, want %d", len(got), len(snapshot))
	}
	for i := range snapshot {
		if !proto.Equal(got[i], snapshot[i]) {
			t.Fatalf("row %d after ReplaceAll:\n got  %v\n want %v", i, got[i], snapshot[i])
		}
	}
}

// A node upgraded in place opens a database created before Phase 2's columns
// existed. Open must add them, keep the existing rows (attempt 0, no key), and
// leave every write path working. Opening it a second time must be a no-op.
func TestOpenAddsPhase2ColumnsToAnOldDatabase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "jobs.db")

	// The schema exactly as it was before Phase 2.
	old, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatalf("open old database: %v", err)
	}
	if _, err := old.Exec(`
		CREATE TABLE jobs (
		    id          TEXT    PRIMARY KEY,
		    payload     BLOB    NOT NULL,
		    status      INTEGER NOT NULL DEFAULT 0,
		    retry_count INTEGER NOT NULL DEFAULT 0,
		    run_after   INTEGER NOT NULL DEFAULT 0
		);
		INSERT INTO jobs (id, payload, status, retry_count, run_after) VALUES ('legacy', x'70', 1, 2, 42);
	`); err != nil {
		t.Fatalf("create old schema: %v", err)
	}
	old.Close()

	for round := 1; round <= 2; round++ {
		st, err := Open(path)
		if err != nil {
			t.Fatalf("round %d: Open: %v", round, err)
		}

		got, err := st.GetByID("legacy")
		if err != nil || got == nil {
			t.Fatalf("round %d: GetByID: %v %v", round, got, err)
		}
		want := &pb.Job{Id: "legacy", Payload: []byte("p"), Status: pb.JobStatus_RUNNING, RetryCount: 2, RunAfter: 42}
		if round == 2 {
			// written in round 1
			want.Attempt, want.RescueCount, want.FailureReason = 7, 1, "boom"
		}
		if !proto.Equal(got, want) {
			t.Fatalf("round %d: legacy row:\n got  %v\n want %v", round, got, want)
		}

		if round == 1 {
			got.Attempt = 7
			got.RescueCount = 1
			got.FailureReason = "boom"
			if err := st.UpdateStatus(got); err != nil {
				t.Fatalf("UpdateStatus on a migrated row: %v", err)
			}
			if err := st.Save(&pb.Job{Id: "new", Payload: []byte("n"), Attempt: 1, IdempotencyKey: "k"}); err != nil {
				t.Fatalf("Save on a migrated database: %v", err)
			}
		} else if got, _ := st.GetByID("new"); got == nil || got.IdempotencyKey != "k" {
			t.Fatalf("round 2: row saved after migration = %v, want key k", got)
		}
		st.Close()
	}
}

// The idempotency key is written once at submit and must survive everything
// after it: status updates (which do not write it) and a snapshot restore.
func TestIdempotencyKeyIsWrittenOnceAndKept(t *testing.T) {
	st := openTemp(t)

	job := &pb.Job{Id: "a", Payload: []byte("p"), IdempotencyKey: "key-1"}
	if err := st.Save(job); err != nil {
		t.Fatalf("Save: %v", err)
	}

	update := &pb.Job{Id: "a", Status: pb.JobStatus_RUNNING, Attempt: 1} // no key on the update
	if err := st.UpdateStatus(update); err != nil {
		t.Fatalf("UpdateStatus: %v", err)
	}
	if got, _ := st.GetByID("a"); got.IdempotencyKey != "key-1" || got.Attempt != 1 {
		t.Fatalf("after UpdateStatus: key=%q attempt=%d, want key-1 and attempt 1", got.IdempotencyKey, got.Attempt)
	}

	if err := st.ReplaceAll([]*pb.Job{{Id: "b", Payload: []byte("q"), IdempotencyKey: "key-2"}}); err != nil {
		t.Fatalf("ReplaceAll: %v", err)
	}
	if got, _ := st.GetByID("b"); got == nil || got.IdempotencyKey != "key-2" {
		t.Fatalf("after ReplaceAll: %v, want key-2", got)
	}
}

// rescue_count and failure_reason change after submit, so UpdateStatus must
// write them; Save and ReplaceAll must carry them too.
func TestRescueCountAndFailureReasonRoundTrip(t *testing.T) {
	st := openTemp(t)

	if err := st.Save(&pb.Job{Id: "a", Payload: []byte("p")}); err != nil {
		t.Fatalf("Save: %v", err)
	}
	failed := &pb.Job{Id: "a", Status: pb.JobStatus_PERMANENTLY_FAILED, Attempt: 3, RescueCount: 3,
		FailureReason: "abandoned: rescued 3 times with no heartbeat (last attempt 3)"}
	if err := st.UpdateStatus(failed); err != nil {
		t.Fatalf("UpdateStatus: %v", err)
	}
	got, _ := st.GetByID("a")
	if got.RescueCount != 3 || got.FailureReason != failed.FailureReason {
		t.Fatalf("after UpdateStatus: rescues=%d reason=%q", got.RescueCount, got.FailureReason)
	}

	snap := []*pb.Job{{Id: "b", Payload: []byte("q"), Status: pb.JobStatus_PENDING, RetryCount: 1, RescueCount: 2, FailureReason: "boom"}}
	if err := st.ReplaceAll(snap); err != nil {
		t.Fatalf("ReplaceAll: %v", err)
	}
	unfinished, err := st.GetUnfinished()
	if err != nil {
		t.Fatalf("GetUnfinished: %v", err)
	}
	if len(unfinished) != 1 || !proto.Equal(unfinished[0], snap[0]) {
		t.Fatalf("after ReplaceAll: %v, want %v", unfinished, snap[0])
	}
}
