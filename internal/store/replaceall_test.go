package store

import (
	"path/filepath"
	"testing"

	pb "job-queue/proto"
)

func openTemp(t *testing.T) *Store {
	t.Helper()
	st, err := Open(filepath.Join(t.TempDir(), "jobs.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { st.Close() })
	return st
}

// An unrecognised or mistyped pragma in the DSN is ignored silently by SQLite —
// the database just opens with the old defaults. Assert the settings actually
// took, rather than trusting the connection string.
func TestConnectionPragmasApplied(t *testing.T) {
	st := openTemp(t)

	var journal string
	if err := st.db.QueryRow(`PRAGMA journal_mode`).Scan(&journal); err != nil {
		t.Fatalf("PRAGMA journal_mode: %v", err)
	}
	if journal != "wal" {
		t.Fatalf("journal_mode = %q, want wal", journal)
	}

	var synchronous int
	if err := st.db.QueryRow(`PRAGMA synchronous`).Scan(&synchronous); err != nil {
		t.Fatalf("PRAGMA synchronous: %v", err)
	}
	if synchronous != 1 {
		t.Fatalf("synchronous = %d, want 1 (NORMAL)", synchronous)
	}
}

// ReplaceAll is how FSM.Restore drags the database to the same point in history
// as a restored snapshot: rows not in the snapshot must disappear, not linger.
func TestReplaceAllDropsRowsAbsentFromSnapshot(t *testing.T) {
	st := openTemp(t)

	for _, id := range []string{"old-1", "old-2"} {
		if err := st.Save(&pb.Job{Id: id, Payload: []byte("p"), Status: pb.JobStatus_PENDING}); err != nil {
			t.Fatalf("Save %s: %v", id, err)
		}
	}

	snapshot := []*pb.Job{
		{Id: "new-1", Payload: []byte("x"), Status: pb.JobStatus_RUNNING, RetryCount: 2, RunAfter: 42},
		{Id: "old-1", Payload: []byte("p"), Status: pb.JobStatus_COMPLETED},
	}
	if err := st.ReplaceAll(snapshot); err != nil {
		t.Fatalf("ReplaceAll: %v", err)
	}

	if got, err := st.GetByID("old-2"); err != nil || got != nil {
		t.Fatalf("old-2 survived ReplaceAll: job=%v err=%v", got, err)
	}

	got, err := st.GetByID("new-1")
	if err != nil {
		t.Fatalf("GetByID new-1: %v", err)
	}
	if got == nil {
		t.Fatal("new-1 missing after ReplaceAll")
	}
	if got.Status != pb.JobStatus_RUNNING || got.RetryCount != 2 || got.RunAfter != 42 {
		t.Fatalf("new-1 = status:%v retry:%d run_after:%d, want RUNNING/2/42", got.Status, got.RetryCount, got.RunAfter)
	}

	overwritten, err := st.GetByID("old-1")
	if err != nil {
		t.Fatalf("GetByID old-1: %v", err)
	}
	if overwritten.Status != pb.JobStatus_COMPLETED {
		t.Fatalf("old-1 status = %v, want COMPLETED (snapshot value)", overwritten.Status)
	}
}

func TestReplaceAllWithEmptySnapshotClearsTable(t *testing.T) {
	st := openTemp(t)
	if err := st.Save(&pb.Job{Id: "a", Payload: []byte("p"), Status: pb.JobStatus_PENDING}); err != nil {
		t.Fatalf("Save: %v", err)
	}

	if err := st.ReplaceAll(nil); err != nil {
		t.Fatalf("ReplaceAll: %v", err)
	}

	unfinished, err := st.GetUnfinished()
	if err != nil {
		t.Fatalf("GetUnfinished: %v", err)
	}
	if len(unfinished) != 0 {
		t.Fatalf("table not empty after ReplaceAll(nil): %d rows", len(unfinished))
	}
}

// A failed ReplaceAll must leave the previous contents intact rather than a
// half-written table — otherwise a crash mid-restore corrupts the mirror.
func TestReplaceAllRollsBackOnBadRow(t *testing.T) {
	st := openTemp(t)
	if err := st.Save(&pb.Job{Id: "keep", Payload: []byte("p"), Status: pb.JobStatus_PENDING}); err != nil {
		t.Fatalf("Save: %v", err)
	}

	// Duplicate primary key inside the batch: the second insert must fail.
	bad := []*pb.Job{
		{Id: "dup", Payload: []byte("x"), Status: pb.JobStatus_PENDING},
		{Id: "dup", Payload: []byte("y"), Status: pb.JobStatus_PENDING},
	}
	if err := st.ReplaceAll(bad); err == nil {
		t.Fatal("ReplaceAll with a duplicate id succeeded, want error")
	}

	got, err := st.GetByID("keep")
	if err != nil {
		t.Fatalf("GetByID: %v", err)
	}
	if got == nil {
		t.Fatal("original row lost after a failed ReplaceAll — transaction did not roll back")
	}
}
