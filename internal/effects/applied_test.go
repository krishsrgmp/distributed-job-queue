package effects

import (
	"fmt"
	"sync"
	"testing"
)

// Many writers race to apply the same job's effect, each through its own store
// handle (its own SQLite connection), as separate worker processes would.
// Exactly one may win, and every loser must be told the same winner.
func TestApplyFirstWriteWinsAcrossHandles(t *testing.T) {
	dir := t.TempDir()
	const writers = 8

	stores := make([]*AppliedStore, writers)
	for i := range stores {
		s, err := OpenApplied(dir)
		if err != nil {
			t.Fatalf("OpenApplied %d: %v", i, err)
		}
		defer s.Close()
		stores[i] = s
	}

	type outcome struct {
		mine   string
		winner Applied
		won    bool
		err    error
	}
	results := make([]outcome, writers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range stores {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			mine := fmt.Sprintf("exec-%d", i)
			w, won, err := stores[i].Apply(Applied{
				JobID: "job-1", ExecutionID: mine, WorkerID: fmt.Sprintf("w%d", i),
				Attempt: int32(i + 1), AtUnixNano: int64(i),
			})
			results[i] = outcome{mine, w, won, err}
		}(i)
	}
	close(start)
	wg.Wait()

	var winners []string
	for i, r := range results {
		if r.err != nil {
			t.Fatalf("writer %d: %v", i, r.err)
		}
		if r.won {
			winners = append(winners, r.mine)
			if r.winner.ExecutionID != r.mine {
				t.Fatalf("writer %d won but was told the winner is %q", i, r.winner.ExecutionID)
			}
		}
	}
	if len(winners) != 1 {
		t.Fatalf("%d writers won (%v), want exactly 1", len(winners), winners)
	}
	for i, r := range results {
		if r.winner.ExecutionID != winners[0] {
			t.Fatalf("writer %d was told winner %q, want %q", i, r.winner.ExecutionID, winners[0])
		}
	}

	rows, err := ReadApplied(dir)
	if err != nil {
		t.Fatalf("ReadApplied: %v", err)
	}
	if len(rows) != 1 || rows[0].ExecutionID != winners[0] {
		t.Fatalf("store holds %v, want one row for %s", rows, winners[0])
	}
}

// The order of writes doesn't matter: whoever writes first keeps the effect,
// including an older attempt that writes before a newer one (the worker-pause
// timeline). Other jobs are unaffected.
func TestApplyKeepsFirstWriterWhateverItsAttempt(t *testing.T) {
	dir := t.TempDir()
	s, err := OpenApplied(dir)
	if err != nil {
		t.Fatalf("OpenApplied: %v", err)
	}
	defer s.Close()

	stale := Applied{JobID: "job", ExecutionID: "stale-exec", WorkerID: "w1", Attempt: 1, AtUnixNano: 1}
	current := Applied{JobID: "job", ExecutionID: "current-exec", WorkerID: "w3", Attempt: 2, AtUnixNano: 2}
	other := Applied{JobID: "other", ExecutionID: "other-exec", WorkerID: "w2", Attempt: 1, AtUnixNano: 3}

	if w, won, err := s.Apply(stale); err != nil || !won || w != stale {
		t.Fatalf("first write: winner=%v won=%t err=%v", w, won, err)
	}
	if w, won, err := s.Apply(current); err != nil || won || w != stale {
		t.Fatalf("second write: winner=%v won=%t err=%v, want the first write kept", w, won, err)
	}
	if _, won, err := s.Apply(other); err != nil || !won {
		t.Fatalf("other job: won=%t err=%v, want its own effect applied", won, err)
	}
	// Retrying the winning execution is also a no-op that reports itself.
	if w, won, err := s.Apply(stale); err != nil || won || w != stale {
		t.Fatalf("retried winner: winner=%v won=%t err=%v", w, won, err)
	}

	rows, err := ReadApplied(dir)
	if err != nil {
		t.Fatalf("ReadApplied: %v", err)
	}
	if len(rows) != 2 || rows[0] != stale || rows[1] != other {
		t.Fatalf("store holds %v, want [%v %v]", rows, stale, other)
	}
}

func TestReadAppliedMissingStoreIsAnError(t *testing.T) {
	if _, err := ReadApplied(t.TempDir()); err == nil {
		t.Fatal("ReadApplied on a directory with no store succeeded")
	}
}
