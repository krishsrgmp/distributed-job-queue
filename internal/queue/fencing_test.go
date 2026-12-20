package queue

import (
	"errors"
	"testing"
	"time"

	pb "job-queue/proto"

	"google.golang.org/protobuf/proto"
)

const fenceBase = 1_700_000_000

// dispatched returns a queue holding one job, "job", already dispatched once
// (RUNNING on attempt 1).
func dispatched(t *testing.T) *Queue {
	t.Helper()
	q := New()
	if _, err := q.EnqueueWithID("job", []byte("p"), 0); err != nil {
		t.Fatalf("EnqueueWithID: %v", err)
	}
	got, err := q.PollAt(fenceBase)
	if err != nil {
		t.Fatalf("PollAt: %v", err)
	}
	if got.Attempt != 1 {
		t.Fatalf("first dispatch attempt = %d, want 1", got.Attempt)
	}
	return q
}

// redispatched is the Phase 1 worker-pause state: attempt 1 was reclaimed by
// the watchdog and the job went out again as attempt 2.
func redispatched(t *testing.T) *Queue {
	t.Helper()
	q := dispatched(t)
	if err := q.RequeueStaleAt("job", fenceBase+15); err != nil {
		t.Fatalf("RequeueStaleAt: %v", err)
	}
	got, err := q.PollAt(fenceBase + 15)
	if err != nil {
		t.Fatalf("PollAt after requeue: %v", err)
	}
	if got.Attempt != 2 {
		t.Fatalf("second dispatch attempt = %d, want 2", got.Attempt)
	}
	return q
}

func assertUnchanged(t *testing.T, q *Queue, jobs []*pb.Job, order []string) {
	t.Helper()
	gotJobs, gotOrder := q.Export()
	if len(gotJobs) != len(jobs) {
		t.Fatalf("job count changed: %d -> %d", len(jobs), len(gotJobs))
	}
	for i := range jobs {
		if !proto.Equal(jobs[i], gotJobs[i]) {
			t.Fatalf("job changed:\n before %v\n after  %v", jobs[i], gotJobs[i])
		}
	}
	if len(order) != len(gotOrder) {
		t.Fatalf("order changed: %v -> %v", order, gotOrder)
	}
	for i := range order {
		if order[i] != gotOrder[i] {
			t.Fatalf("order changed: %v -> %v", order, gotOrder)
		}
	}
}

// Attempt counts dispatches, and nothing else: requeue and fail leave it alone,
// every poll bumps it.
func TestPollAtIncrementsAttemptOnEveryDispatch(t *testing.T) {
	q := New()
	job, err := q.EnqueueWithID("job", []byte("p"), 0)
	if err != nil {
		t.Fatalf("EnqueueWithID: %v", err)
	}
	if job.Attempt != 0 {
		t.Fatalf("new job attempt = %d, want 0", job.Attempt)
	}

	got, _ := q.PollAt(fenceBase)
	if got.Attempt != 1 {
		t.Fatalf("attempt after 1st dispatch = %d, want 1", got.Attempt)
	}

	if err := q.RequeueStaleAt("job", fenceBase); err != nil {
		t.Fatalf("RequeueStaleAt: %v", err)
	}
	if cur, _ := q.Get("job"); cur.Attempt != 1 || cur.RetryCount != 0 {
		t.Fatalf("after requeue: attempt=%d retry=%d, want attempt 1 retry 0", cur.Attempt, cur.RetryCount)
	}

	got, _ = q.PollAt(fenceBase)
	if got.Attempt != 2 {
		t.Fatalf("attempt after 2nd dispatch = %d, want 2", got.Attempt)
	}

	if err := q.FailAt("job", 2, "boom", fenceBase); err != nil {
		t.Fatalf("FailAt: %v", err)
	}
	if cur, _ := q.Get("job"); cur.Attempt != 2 || cur.RetryCount != 1 {
		t.Fatalf("after fail: attempt=%d retry=%d, want attempt 2 retry 1", cur.Attempt, cur.RetryCount)
	}

	got, err = q.PollAt(fenceBase + 10) // past the 2 s backoff
	if err != nil {
		t.Fatalf("PollAt after backoff: %v", err)
	}
	if got.Attempt != 3 {
		t.Fatalf("attempt after 3rd dispatch = %d, want 3", got.Attempt)
	}
}

// The Phase 1 bug, at queue level: the reclaimed attempt reports first and must
// not complete the job that attempt 2 is now running.
func TestStaleCompleteIsRejectedAndLeavesJobUnchanged(t *testing.T) {
	q := redispatched(t)
	jobs, order := q.Export()

	err := q.Complete("job", 1)
	if !errors.Is(err, ErrStaleAttempt) {
		t.Fatalf("Complete(attempt 1) = %v, want ErrStaleAttempt", err)
	}
	if want := "queue: stale attempt: attempt 1 superseded, job is on attempt 2"; err.Error() != want {
		t.Fatalf("error = %q, want %q", err, want)
	}
	assertUnchanged(t, q, jobs, order)

	if err := q.Complete("job", 2); err != nil {
		t.Fatalf("Complete(attempt 2): %v", err)
	}
	if cur, _ := q.Get("job"); cur.Status != pb.JobStatus_COMPLETED {
		t.Fatalf("status = %v, want COMPLETED", cur.Status)
	}
}

// A stale failure must not push a job that is running elsewhere into backoff,
// burn a retry, or put it back in the scan order.
func TestStaleFailIsRejectedAndLeavesJobUnchanged(t *testing.T) {
	q := redispatched(t)
	jobs, order := q.Export()

	if err := q.FailAt("job", 1, "late failure", fenceBase+30); !errors.Is(err, ErrStaleAttempt) {
		t.Fatalf("FailAt(attempt 1) = %v, want ErrStaleAttempt", err)
	}
	assertUnchanged(t, q, jobs, order)
}

// A heartbeat from a reclaimed attempt must not keep the new attempt's job
// looking alive, and the current attempt's heartbeat still must.
func TestStaleHeartbeatIsRejectedAndDoesNotRefresh(t *testing.T) {
	q := redispatched(t)
	old := time.Now().Add(-time.Hour)
	q.heartbeats["job"] = old

	if err := q.Heartbeat("job", 1); !errors.Is(err, ErrStaleAttempt) {
		t.Fatalf("Heartbeat(attempt 1) = %v, want ErrStaleAttempt", err)
	}
	if got := q.heartbeats["job"]; !got.Equal(old) {
		t.Fatalf("stale heartbeat refreshed the deadline: %v -> %v", old, got)
	}

	if err := q.Heartbeat("job", 2); err != nil {
		t.Fatalf("Heartbeat(attempt 2): %v", err)
	}
	if got := q.heartbeats["job"]; !got.After(old) {
		t.Fatalf("current heartbeat did not refresh the deadline")
	}
}

// A completion retried after a lost response finds its own commit and succeeds
// without changing anything. Any other attempt is still stale.
func TestCompleteRetryOnSameAttemptIsIdempotent(t *testing.T) {
	q := dispatched(t)
	if err := q.Complete("job", 1); err != nil {
		t.Fatalf("first Complete: %v", err)
	}
	jobs, order := q.Export()

	if err := q.Complete("job", 1); err != nil {
		t.Fatalf("retried Complete on the same attempt = %v, want nil", err)
	}
	assertUnchanged(t, q, jobs, order)

	if err := q.Complete("job", 2); !errors.Is(err, ErrStaleAttempt) {
		t.Fatalf("Complete(attempt 2) on a job completed by attempt 1 = %v, want ErrStaleAttempt", err)
	}
}

// Reclaimed but not yet re-dispatched: the job is PENDING on the same attempt.
// The worker's lease is dead because the job is no longer RUNNING, so every
// report from it is a bad transition, and FailJob has no idempotent case.
func TestReportsOnAReclaimedJobAreBadTransitions(t *testing.T) {
	q := dispatched(t)
	if err := q.RequeueStaleAt("job", fenceBase+15); err != nil {
		t.Fatalf("RequeueStaleAt: %v", err)
	}
	jobs, order := q.Export()

	if err := q.Complete("job", 1); !errors.Is(err, ErrBadTransition) {
		t.Fatalf("Complete = %v, want ErrBadTransition", err)
	}
	if err := q.FailAt("job", 1, "boom", fenceBase+20); !errors.Is(err, ErrBadTransition) {
		t.Fatalf("FailAt = %v, want ErrBadTransition", err)
	}
	if err := q.Heartbeat("job", 1); !errors.Is(err, ErrBadTransition) {
		t.Fatalf("Heartbeat = %v, want ErrBadTransition", err)
	}
	assertUnchanged(t, q, jobs, order)
}

// A job that was never dispatched has attempt 0, and attempt 0 is never a
// lease: the status check still refuses it.
func TestNeverDispatchedJobRejectsAttemptZero(t *testing.T) {
	q := New()
	if _, err := q.EnqueueWithID("job", []byte("p"), 0); err != nil {
		t.Fatalf("EnqueueWithID: %v", err)
	}
	if err := q.Complete("job", 0); !errors.Is(err, ErrBadTransition) {
		t.Fatalf("Complete(attempt 0) = %v, want ErrBadTransition", err)
	}
	if err := q.Heartbeat("job", 0); !errors.Is(err, ErrBadTransition) {
		t.Fatalf("Heartbeat(attempt 0) = %v, want ErrBadTransition", err)
	}
}

// The token is replicated state, so it must travel through a snapshot.
func TestAttemptSurvivesExportImport(t *testing.T) {
	src := redispatched(t)
	jobs, order := src.Export()

	dst := New()
	dst.Import(jobs, order)

	if cur, _ := dst.Get("job"); cur.Attempt != 2 {
		t.Fatalf("attempt after Import = %d, want 2", cur.Attempt)
	}
	if err := dst.Complete("job", 1); !errors.Is(err, ErrStaleAttempt) {
		t.Fatalf("restored queue accepted the stale attempt: %v", err)
	}
	if err := dst.Complete("job", 2); err != nil {
		t.Fatalf("restored queue rejected the current attempt: %v", err)
	}
}
