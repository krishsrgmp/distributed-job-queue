package queue

import (
	"errors"
	"fmt"
	"testing"

	pb "job-queue/proto"
)

// dispatchAndRescue dispatches the only job and has the watchdog reclaim it,
// as happens each time a worker running a poison pill dies.
func dispatchAndRescue(t *testing.T, q *Queue, now int64) {
	t.Helper()
	if _, err := q.PollAt(now); err != nil {
		t.Fatalf("PollAt: %v", err)
	}
	if err := q.RequeueStaleAt("job", now); err != nil {
		t.Fatalf("RequeueStaleAt: %v", err)
	}
}

// Each rescue below the cap requeues the job and counts; the rescue that
// reaches MaxRescues ends it, with a reason, and it is never dispatched again.
func TestRescueCapEndsAPoisonPill(t *testing.T) {
	q := New()
	if _, err := q.EnqueueWithID("job", []byte("p"), 0); err != nil {
		t.Fatalf("EnqueueWithID: %v", err)
	}

	for i := int32(1); i < MaxRescues; i++ {
		dispatchAndRescue(t, q, fenceBase)
		cur, _ := q.Get("job")
		if cur.Status != pb.JobStatus_PENDING || cur.RescueCount != i || cur.RetryCount != 0 || cur.FailureReason != "" {
			t.Fatalf("after rescue %d: status=%v rescues=%d retry=%d reason=%q, want PENDING, %d rescues, 0 retries, no reason",
				i, cur.Status, cur.RescueCount, cur.RetryCount, cur.FailureReason, i)
		}
	}

	dispatchAndRescue(t, q, fenceBase)
	cur, _ := q.Get("job")
	if cur.Status != pb.JobStatus_PERMANENTLY_FAILED || cur.RescueCount != MaxRescues {
		t.Fatalf("after rescue %d: status=%v rescues=%d, want PERMANENTLY_FAILED with %d rescues",
			MaxRescues, cur.Status, cur.RescueCount, MaxRescues)
	}
	want := fmt.Sprintf("abandoned: rescued %d times with no heartbeat (last attempt %d)", MaxRescues, MaxRescues)
	if cur.FailureReason != want {
		t.Fatalf("reason = %q, want %q", cur.FailureReason, want)
	}
	if _, err := q.PollAt(fenceBase + 1000); !errors.Is(err, ErrNoJobAvailable) {
		t.Fatalf("a permanently failed job was dispatched again: %v", err)
	}
	if _, ok := q.heartbeats["job"]; ok {
		t.Fatal("the failed job is still in the heartbeat map")
	}
	// A late report from the last worker is refused, like any report on a job
	// that is no longer RUNNING.
	if err := q.Complete("job", MaxRescues); !errors.Is(err, ErrBadTransition) {
		t.Fatalf("late completion on the failed job = %v, want ErrBadTransition", err)
	}
}

func TestFailAtStoresTheWorkersReason(t *testing.T) {
	q := dispatched(t)
	if err := q.FailAt("job", 1, "disk full", fenceBase); err != nil {
		t.Fatalf("FailAt: %v", err)
	}
	if cur, _ := q.Get("job"); cur.FailureReason != "disk full" {
		t.Fatalf("reason = %q, want %q", cur.FailureReason, "disk full")
	}
}

// Failures and rescues draw on separate budgets, and between them they bound
// dispatches at 6: 3 failures and 2 rescues leave the job alive, and whatever
// ends its 6th dispatch (a 4th failure or a 3rd rescue) ends the job.
func TestFailuresAndRescuesBoundDispatchesAtSix(t *testing.T) {
	for _, last := range []string{"fail", "rescue"} {
		t.Run("sixth dispatch ends in a "+last, func(t *testing.T) {
			q := New()
			if _, err := q.EnqueueWithID("job", []byte("p"), 0); err != nil {
				t.Fatalf("EnqueueWithID: %v", err)
			}
			now := int64(fenceBase)
			dispatch := func() *pb.Job {
				now += 100 // past any backoff
				got, err := q.PollAt(now)
				if err != nil {
					t.Fatalf("PollAt: %v", err)
				}
				return got
			}

			for _, step := range []string{"fail", "rescue", "fail", "rescue", "fail"} {
				got := dispatch()
				var err error
				if step == "fail" {
					err = q.FailAt("job", got.Attempt, "boom", now)
				} else {
					err = q.RequeueStaleAt("job", now)
				}
				if err != nil {
					t.Fatalf("%s on attempt %d: %v", step, got.Attempt, err)
				}
			}
			cur, _ := q.Get("job")
			if cur.Status != pb.JobStatus_PENDING || cur.RetryCount != 3 || cur.RescueCount != 2 || cur.Attempt != 5 {
				t.Fatalf("after 3 failures and 2 rescues: status=%v retry=%d rescues=%d attempt=%d, want PENDING 3/2/5",
					cur.Status, cur.RetryCount, cur.RescueCount, cur.Attempt)
			}

			got := dispatch()
			if got.Attempt != 6 {
				t.Fatalf("sixth dispatch is attempt %d", got.Attempt)
			}
			if last == "fail" {
				if err := q.FailAt("job", 6, "boom", now); err != nil {
					t.Fatalf("FailAt: %v", err)
				}
			} else if err := q.RequeueStaleAt("job", now); err != nil {
				t.Fatalf("RequeueStaleAt: %v", err)
			}
			if cur, _ := q.Get("job"); cur.Status != pb.JobStatus_PERMANENTLY_FAILED {
				t.Fatalf("after the sixth dispatch: status=%v, want PERMANENTLY_FAILED", cur.Status)
			}
			if _, err := q.PollAt(now + 1000); !errors.Is(err, ErrNoJobAvailable) {
				t.Fatalf("a seventh dispatch happened: %v", err)
			}
		})
	}
}
