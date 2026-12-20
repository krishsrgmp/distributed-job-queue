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

// A node upgraded in place opens a database created before the attempt column
// existed. Open must add the column, keep the existing rows (attempt 0), and
// leave every write path working. Opening it a second time must be a no-op.
func TestOpenAddsAttemptColumnToAnOldDatabase(t *testing.T) {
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
			want.Attempt = 7 // written in round 1
		}
		if !proto.Equal(got, want) {
			t.Fatalf("round %d: legacy row:\n got  %v\n want %v", round, got, want)
		}

		if round == 1 {
			got.Attempt = 7
			if err := st.UpdateStatus(got); err != nil {
				t.Fatalf("UpdateStatus on a migrated row: %v", err)
			}
			if err := st.Save(&pb.Job{Id: "new", Payload: []byte("n"), Attempt: 1}); err != nil {
				t.Fatalf("Save on a migrated database: %v", err)
			}
		}
		st.Close()
	}
}
