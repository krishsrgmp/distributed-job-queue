package store

import (
	"path/filepath"
	"testing"

	pb "job-queue/proto"
)

func TestRunAfterAndPermanentlyFailedRoundTrip(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "jobs.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	job := &pb.Job{Id: "abc", Payload: []byte("p"), Status: pb.JobStatus_PENDING, RetryCount: 2, RunAfter: 1234567890}
	if err := st.Save(job); err != nil {
		t.Fatalf("Save: %v", err)
	}

	job.Status = pb.JobStatus_PERMANENTLY_FAILED
	job.RetryCount = 4
	job.RunAfter = 0
	if err := st.UpdateStatus(job); err != nil {
		t.Fatalf("UpdateStatus: %v", err)
	}

	got, err := st.GetByID("abc")
	if err != nil {
		t.Fatalf("GetByID: %v", err)
	}
	if got.Status != pb.JobStatus_PERMANENTLY_FAILED {
		t.Fatalf("status = %v, want PERMANENTLY_FAILED", got.Status)
	}
	if got.RetryCount != 4 {
		t.Fatalf("retry_count = %d, want 4", got.RetryCount)
	}
	if got.RunAfter != 0 {
		t.Fatalf("run_after = %d, want 0", got.RunAfter)
	}
}
