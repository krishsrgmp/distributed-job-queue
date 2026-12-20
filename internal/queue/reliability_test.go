package queue

import (
	"testing"
	"time"

	pb "job-queue/proto"
)

func TestFailBackoffThenPermanentFailure(t *testing.T) {
	q := New()
	job, _ := q.Enqueue([]byte("x"))

	for i := 1; i <= maxRetries; i++ {
		got, err := q.Poll()
		if err != nil {
			t.Fatalf("attempt %d: Poll: %v", i, err)
		}
		if got.Id != job.Id {
			t.Fatalf("attempt %d: polled wrong job", i)
		}

		before := time.Now().Unix()
		if err := q.Fail(job.Id, got.Attempt, "boom"); err != nil {
			t.Fatalf("attempt %d: Fail: %v", i, err)
		}

		cur, _ := q.Get(job.Id)
		if cur.Status != pb.JobStatus_PENDING {
			t.Fatalf("attempt %d: status = %v, want PENDING", i, cur.Status)
		}
		if cur.RetryCount != int32(i) {
			t.Fatalf("attempt %d: retry_count = %d, want %d", i, cur.RetryCount, i)
		}
		wantBackoff := int64(1) << uint(i)
		if cur.RunAfter < before+wantBackoff {
			t.Fatalf("attempt %d: run_after too soon: %d < %d", i, cur.RunAfter, before+wantBackoff)
		}

		// Not yet eligible — Poll should skip it and report empty.
		if _, err := q.Poll(); err != ErrNoJobAvailable {
			t.Fatalf("attempt %d: expected job to be ineligible immediately after Fail, got err=%v", i, err)
		}

		// Force it eligible for the next iteration (bypassing the real
		// backoff wait — Get() returns a copy, so mutate the queue's
		// internal job directly since this test lives in-package).
		q.jobs[job.Id].RunAfter = 0
	}

	// 4th failure should permanently fail the job.
	got, err := q.Poll()
	if err != nil {
		t.Fatalf("final Poll: %v", err)
	}
	if err := q.Fail(got.Id, got.Attempt, "boom again"); err != nil {
		t.Fatalf("final Fail: %v", err)
	}
	cur, _ := q.Get(job.Id)
	if cur.Status != pb.JobStatus_PERMANENTLY_FAILED {
		t.Fatalf("status = %v, want PERMANENTLY_FAILED", cur.Status)
	}
	if cur.RetryCount != maxRetries+1 {
		t.Fatalf("retry_count = %d, want %d", cur.RetryCount, maxRetries+1)
	}

	// Permanently failed jobs must never be polled again.
	if _, err := q.Poll(); err != ErrNoJobAvailable {
		t.Fatalf("expected no job available after permanent failure, got %v", err)
	}
}

func TestPollSkipsFutureRunAfterAndFindsLaterEligibleJob(t *testing.T) {
	q := New()
	future, _ := q.EnqueueDelayed([]byte("later"), time.Now().Unix()+3600)
	now, _ := q.Enqueue([]byte("now"))

	got, err := q.Poll()
	if err != nil {
		t.Fatalf("Poll: %v", err)
	}
	if got.Id != now.Id {
		t.Fatalf("Poll returned %s, want the immediately-eligible job %s", got.Id, now.Id)
	}

	// The delayed job should still be sitting there, untouched.
	still, _ := q.Get(future.Id)
	if still.Status != pb.JobStatus_PENDING {
		t.Fatalf("delayed job status = %v, want PENDING", still.Status)
	}

	if _, err := q.Poll(); err != ErrNoJobAvailable {
		t.Fatalf("expected no eligible job left, got %v", err)
	}
}

func TestHeartbeatAndStaleRequeue(t *testing.T) {
	q := New()
	job, _ := q.Enqueue([]byte("x"))
	got, err := q.Poll()
	if err != nil {
		t.Fatalf("Poll: %v", err)
	}
	if got.Id != job.Id {
		t.Fatalf("wrong job polled")
	}

	// Fresh heartbeat: not stale.
	if err := q.Heartbeat(job.Id, got.Attempt); err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}
	if stale := q.StaleRunningJobs(10 * time.Millisecond); len(stale) != 0 {
		t.Fatalf("expected no stale jobs right after a heartbeat, got %v", stale)
	}

	time.Sleep(20 * time.Millisecond)
	stale := q.StaleRunningJobs(10 * time.Millisecond)
	if len(stale) != 1 || stale[0] != job.Id {
		t.Fatalf("StaleRunningJobs = %v, want [%s]", stale, job.Id)
	}

	if err := q.RequeueStale(job.Id); err != nil {
		t.Fatalf("RequeueStale: %v", err)
	}
	cur, _ := q.Get(job.Id)
	if cur.Status != pb.JobStatus_PENDING {
		t.Fatalf("status = %v, want PENDING", cur.Status)
	}
	if cur.RetryCount != 0 {
		t.Fatalf("retry_count = %d, want 0 (heartbeat requeue must not count as a retry)", cur.RetryCount)
	}

	// Immediately eligible again.
	got2, err := q.Poll()
	if err != nil {
		t.Fatalf("Poll after requeue: %v", err)
	}
	if got2.Id != job.Id {
		t.Fatalf("wrong job polled after requeue")
	}
}
