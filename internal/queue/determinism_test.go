package queue

import (
	"testing"
	"time"

	pb "job-queue/proto"
)

// seed builds a queue with a fixed, non-trivial job set: two immediately
// eligible jobs and one delayed past `base`. Insertion is identical every time,
// which is what lets two independently-built queues be compared.
func seed(t *testing.T, base int64) *Queue {
	t.Helper()
	q := New()
	if _, err := q.EnqueueWithID("id-a", []byte("a"), 0); err != nil {
		t.Fatalf("EnqueueWithID a: %v", err)
	}
	if _, err := q.EnqueueWithID("id-b", []byte("b"), base+100); err != nil {
		t.Fatalf("EnqueueWithID b: %v", err)
	}
	if _, err := q.EnqueueWithID("id-c", []byte("c"), 0); err != nil {
		t.Fatalf("EnqueueWithID c: %v", err)
	}
	return q
}

// Two queues fed the same commands with the same timestamps must reach the same
// state. This is the property the Raft FSM depends on: if it fails, replicas
// silently diverge.
func TestSameCommandsSameTimestampsProduceSameState(t *testing.T) {
	const base = 1_700_000_000

	apply := func(q *Queue) {
		if _, err := q.PollAt(base); err != nil {
			t.Fatalf("PollAt: %v", err)
		}
		if err := q.FailAt("id-a", 1, "boom", base); err != nil {
			t.Fatalf("FailAt: %v", err)
		}
		got, err := q.PollAt(base)
		if err != nil {
			t.Fatalf("second PollAt: %v", err)
		}
		if err := q.Complete(got.Id, got.Attempt); err != nil {
			t.Fatalf("Complete: %v", err)
		}
	}

	q1, q2 := seed(t, base), seed(t, base)
	apply(q1)
	apply(q2)

	jobs1, order1 := q1.Export()
	jobs2, order2 := q2.Export()

	if len(jobs1) != len(jobs2) {
		t.Fatalf("job count diverged: %d vs %d", len(jobs1), len(jobs2))
	}
	for i := range jobs1 {
		a, b := jobs1[i], jobs2[i]
		if a.Id != b.Id || a.Status != b.Status || a.RetryCount != b.RetryCount || a.RunAfter != b.RunAfter {
			t.Fatalf("job %d diverged:\n  %v\n  %v", i, a, b)
		}
	}
	if len(order1) != len(order2) {
		t.Fatalf("order length diverged: %d vs %d", len(order1), len(order2))
	}
	for i := range order1 {
		if order1[i] != order2[i] {
			t.Fatalf("order[%d] diverged: %q vs %q", i, order1[i], order2[i])
		}
	}
}

// The whole point of PollAt taking a timestamp: eligibility must follow the
// supplied clock, not the machine's.
func TestPollAtRespectsSuppliedClockNotWallClock(t *testing.T) {
	const base = 1_700_000_000
	q := seed(t, base)

	// id-b is delayed until base+100. Drain the two eligible jobs first.
	for i := 0; i < 2; i++ {
		if _, err := q.PollAt(base); err != nil {
			t.Fatalf("drain %d: %v", i, err)
		}
	}
	if _, err := q.PollAt(base); err != ErrNoJobAvailable {
		t.Fatalf("at base, delayed job should be ineligible, got %v", err)
	}

	got, err := q.PollAt(base + 100)
	if err != nil {
		t.Fatalf("PollAt(base+100): %v", err)
	}
	if got.Id != "id-b" {
		t.Fatalf("polled %q, want id-b once its delay elapsed", got.Id)
	}
}

// FailAt's backoff deadline must be derived from the supplied timestamp, since
// every replica has to compute the same RunAfter.
func TestFailAtDerivesBackoffFromSuppliedClock(t *testing.T) {
	const base = 1_700_000_000
	q := New()
	if _, err := q.EnqueueWithID("id-a", []byte("a"), 0); err != nil {
		t.Fatalf("EnqueueWithID: %v", err)
	}
	if _, err := q.PollAt(base); err != nil {
		t.Fatalf("PollAt: %v", err)
	}
	if err := q.FailAt("id-a", 1, "boom", base); err != nil {
		t.Fatalf("FailAt: %v", err)
	}

	cur, err := q.Get("id-a")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if want := int64(base + 2); cur.RunAfter != want {
		t.Fatalf("run_after = %d, want exactly %d (base + 2^1)", cur.RunAfter, want)
	}
}

func TestPollAtReturnsCloneNotInternalPointer(t *testing.T) {
	q := New()
	if _, err := q.EnqueueWithID("id-a", []byte("a"), 0); err != nil {
		t.Fatalf("EnqueueWithID: %v", err)
	}

	got, err := q.PollAt(1_700_000_000)
	if err != nil {
		t.Fatalf("PollAt: %v", err)
	}
	got.Status = pb.JobStatus_COMPLETED
	got.RetryCount = 99

	cur, err := q.Get("id-a")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if cur.Status != pb.JobStatus_RUNNING || cur.RetryCount != 0 {
		t.Fatalf("mutating the polled job corrupted queue state: status=%v retry=%d", cur.Status, cur.RetryCount)
	}
}

func TestExportImportRoundTrip(t *testing.T) {
	const base = 1_700_000_000
	src := seed(t, base)
	if _, err := src.PollAt(base); err != nil {
		t.Fatalf("PollAt: %v", err)
	}

	jobs, order := src.Export()

	dst := New()
	dst.Import(jobs, order)

	gotJobs, gotOrder := dst.Export()
	if len(gotJobs) != len(jobs) || len(gotOrder) != len(order) {
		t.Fatalf("round trip changed sizes: jobs %d→%d, order %d→%d",
			len(jobs), len(gotJobs), len(order), len(gotOrder))
	}
	for i := range jobs {
		if jobs[i].Id != gotJobs[i].Id || jobs[i].Status != gotJobs[i].Status {
			t.Fatalf("job %d changed across round trip: %v vs %v", i, jobs[i], gotJobs[i])
		}
	}

	// Import must deep-copy: mutating the source slice must not reach dst.
	jobs[0].Status = pb.JobStatus_PERMANENTLY_FAILED
	after, _ := dst.Export()
	if after[0].Status == pb.JobStatus_PERMANENTLY_FAILED {
		t.Fatal("Import aliased the caller's jobs instead of copying them")
	}
}

func TestImportDiscardsPriorState(t *testing.T) {
	const base = 1_700_000_000
	dst := seed(t, base)
	dst.Import(nil, nil)

	jobs, order := dst.Export()
	if len(jobs) != 0 || len(order) != 0 {
		t.Fatalf("Import left %d jobs and %d order entries, want empty", len(jobs), len(order))
	}
	if _, err := dst.Get("id-a"); err != ErrJobNotFound {
		t.Fatalf("Get after empty Import = %v, want ErrJobNotFound", err)
	}
}

// A node that gains leadership has no heartbeat history, so every RUNNING job
// would look abandoned. ResetHeartbeats is what buys workers their grace window.
func TestResetHeartbeatsClearsStaleness(t *testing.T) {
	const base = 1_700_000_000
	q := seed(t, base)
	if _, err := q.PollAt(base); err != nil {
		t.Fatalf("PollAt: %v", err)
	}

	// Simulate a fresh leader: state restored from a snapshot, no heartbeats.
	jobs, order := q.Export()
	promoted := New()
	promoted.Import(jobs, order)

	if stale := promoted.StaleRunningJobs(time.Hour); len(stale) != 1 {
		t.Fatalf("expected the RUNNING job to look stale before reset, got %v", stale)
	}

	if n := promoted.ResetHeartbeats(time.Now()); n != 1 {
		t.Fatalf("ResetHeartbeats reset %d jobs, want 1 (only RUNNING jobs)", n)
	}
	if stale := promoted.StaleRunningJobs(time.Hour); len(stale) != 0 {
		t.Fatalf("expected no stale jobs after reset, got %v", stale)
	}
}

func TestHasEligibleMatchesPollAtWithoutMutating(t *testing.T) {
	const base = 1_700_000_000
	q := seed(t, base)

	if !q.HasEligible(base) {
		t.Fatal("HasEligible(base) = false, want true (two jobs are eligible)")
	}
	// Must not consume anything.
	if !q.HasEligible(base) {
		t.Fatal("HasEligible mutated state — second call disagreed with the first")
	}

	for i := 0; i < 2; i++ {
		if _, err := q.PollAt(base); err != nil {
			t.Fatalf("drain %d: %v", i, err)
		}
	}

	if q.HasEligible(base) {
		t.Fatal("HasEligible(base) = true after draining, want false")
	}
	if !q.HasEligible(base + 100) {
		t.Fatal("HasEligible(base+100) = false, want true (delayed job is now due)")
	}
}
