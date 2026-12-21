package queue

import (
	"errors"
	"testing"

	pb "job-queue/proto"
)

func TestSameKeySamePayloadDeduplicates(t *testing.T) {
	q := New()
	first, dedup, err := q.EnqueueIdempotent("id-1", "key", []byte("p"), 0)
	if err != nil || dedup {
		t.Fatalf("first submit: dedup=%t err=%v", dedup, err)
	}
	if first.IdempotencyKey != "key" {
		t.Fatalf("job key = %q, want %q", first.IdempotencyKey, "key")
	}

	again, dedup, err := q.EnqueueIdempotent("id-2", "key", []byte("p"), 0)
	if err != nil || !dedup {
		t.Fatalf("retried submit: dedup=%t err=%v, want deduplicated", dedup, err)
	}
	if again.Id != "id-1" {
		t.Fatalf("retried submit returned job %s, want id-1", again.Id)
	}

	jobs, order := q.Export()
	if len(jobs) != 1 || len(order) != 1 {
		t.Fatalf("queue holds %d jobs, order %v; want exactly one", len(jobs), order)
	}
	if _, err := q.Get("id-2"); !errors.Is(err, ErrJobNotFound) {
		t.Fatalf("the retry's unused id became a job: %v", err)
	}
}

func TestReusedKeyWithDifferentPayloadIsRejected(t *testing.T) {
	q := New()
	if _, _, err := q.EnqueueIdempotent("id-1", "key", []byte("p"), 0); err != nil {
		t.Fatalf("first submit: %v", err)
	}
	jobsBefore, orderBefore := q.Export()

	_, _, err := q.EnqueueIdempotent("id-2", "key", []byte("different"), 0)
	if !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("err = %v, want ErrIdempotencyConflict", err)
	}
	if want := `queue: idempotency key reused with a different payload: key "key" belongs to job id-1`; err.Error() != want {
		t.Fatalf("error = %q, want %q", err, want)
	}
	assertUnchanged(t, q, jobsBefore, orderBefore)
}

func TestEmptyKeyNeverDeduplicates(t *testing.T) {
	q := New()
	for _, id := range []string{"id-1", "id-2"} {
		if _, dedup, err := q.EnqueueIdempotent(id, "", []byte("p"), 0); err != nil || dedup {
			t.Fatalf("%s: dedup=%t err=%v", id, dedup, err)
		}
	}
	if jobs, _ := q.Export(); len(jobs) != 2 {
		t.Fatalf("got %d jobs, want 2", len(jobs))
	}
}

// RunAfter is rewritten by backoff, so it cannot be part of the comparison: a
// genuine retry arriving after the job has failed once must still dedupe.
func TestDedupSurvivesBackoffRewritingRunAfter(t *testing.T) {
	q := New()
	if _, _, err := q.EnqueueIdempotent("id-1", "key", []byte("p"), 0); err != nil {
		t.Fatalf("submit: %v", err)
	}
	if _, err := q.PollAt(fenceBase); err != nil {
		t.Fatalf("PollAt: %v", err)
	}
	if err := q.FailAt("id-1", 1, "boom", fenceBase); err != nil {
		t.Fatalf("FailAt: %v", err)
	}
	if cur, _ := q.Get("id-1"); cur.RunAfter == 0 {
		t.Fatal("test setup: backoff did not rewrite RunAfter")
	}

	got, dedup, err := q.EnqueueIdempotent("id-2", "key", []byte("p"), 0)
	if err != nil || !dedup || got.Id != "id-1" {
		t.Fatalf("retry after backoff: job=%v dedup=%t err=%v, want id-1 deduplicated", got, dedup, err)
	}
}

// The key index is derived state. A queue rebuilt from a snapshot must rebuild
// it too, or a node that caught up from a snapshot would create duplicates.
func TestImportRebuildsKeyIndex(t *testing.T) {
	src := New()
	if _, _, err := src.EnqueueIdempotent("id-1", "key", []byte("p"), 0); err != nil {
		t.Fatalf("submit: %v", err)
	}
	jobs, order := src.Export()

	dst := New()
	dst.Import(jobs, order)

	got, dedup, err := dst.EnqueueIdempotent("id-2", "key", []byte("p"), 0)
	if err != nil || !dedup || got.Id != "id-1" {
		t.Fatalf("after Import: job=%v dedup=%t err=%v, want id-1 deduplicated", got, dedup, err)
	}
	if _, _, err := dst.EnqueueIdempotent("id-3", "key", []byte("other"), 0); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("after Import, conflicting payload: err = %v", err)
	}
}

func TestEnqueueExistingIndexesKey(t *testing.T) {
	q := New()
	if err := q.EnqueueExisting(&pb.Job{Id: "id-1", Payload: []byte("p"), IdempotencyKey: "key"}); err != nil {
		t.Fatalf("EnqueueExisting: %v", err)
	}
	if got, dedup, err := q.EnqueueIdempotent("id-2", "key", []byte("p"), 0); err != nil || !dedup || got.Id != "id-1" {
		t.Fatalf("job=%v dedup=%t err=%v, want id-1 deduplicated", got, dedup, err)
	}
}
