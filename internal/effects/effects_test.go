package effects

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

// Concurrent appends from two workers' writers, each with several goroutines,
// must come back as whole records: none torn, none lost.
func TestAppendConcurrentRoundTrip(t *testing.T) {
	dir := t.TempDir()
	const perGoroutine = 200

	var wg sync.WaitGroup
	for _, worker := range []string{"w1", "w2"} {
		w, err := Open(dir, worker)
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		for g := 0; g < 4; g++ {
			wg.Add(1)
			go func(g int) {
				defer wg.Done()
				for i := 0; i < perGoroutine; i++ {
					err := w.Append(Record{
						JobID:       fmt.Sprintf("job-%d-%d", g, i),
						WorkerID:    worker,
						ExecutionID: fmt.Sprintf("%s-%d-%d", worker, g, i),
						Outcome:     OutcomeSuccess,
						RetryCount:  int32(i % 3),
						AtUnixNano:  int64(i),
					})
					if err != nil {
						t.Error(err)
						return
					}
				}
			}(g)
		}
	}
	wg.Wait()

	recs, err := ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if want := 2 * 4 * perGoroutine; len(recs) != want {
		t.Fatalf("got %d records, want %d", len(recs), want)
	}
	seen := map[string]bool{}
	for _, r := range recs {
		if seen[r.ExecutionID] {
			t.Fatalf("duplicate execution id %s", r.ExecutionID)
		}
		seen[r.ExecutionID] = true
	}
}

// A torn line must surface as an error, not be skipped.
func TestReadDirRejectsTornLine(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "w.jsonl"), []byte("{\"job_id\":\"a\"}\n{\"job_"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadDir(dir); err == nil {
		t.Fatal("expected an error for a torn record")
	}
}
