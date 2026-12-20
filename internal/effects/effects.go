// Package effects holds the worker's two externally visible traces of a job.
//
// A Record is written for every execution of a job, after the work and before
// the outcome is reported to the coordinator. A job today is only a sleep, so
// running it twice leaves no trace; these records are the trace. Each worker
// appends to its own file, one write per record, so records from different
// workers never interleave and a reader can count exactly how many times each
// job's work was carried out. Writing a record is deliberately not idempotent:
// its point is to expose double execution, not to hide it.
//
// An Applied row (see AppliedStore) is the job's effect proper, the thing a
// real job would do to the outside world. It is idempotent: one row per job,
// first write wins. Together the two show "ran twice, applied once".
package effects

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
)

// Outcome values for Record.Outcome.
const (
	OutcomeSuccess = "success"
	OutcomeFailure = "failure"
)

// Record is one execution of one job by one worker.
type Record struct {
	JobID       string `json:"job_id"`
	WorkerID    string `json:"worker_id"`
	ExecutionID string `json:"execution_id"`
	Outcome     string `json:"outcome"`
	// RetryCount is the job's retry_count as the worker received it from
	// PollJob. Heartbeat rescue does not increment it, so two executions of
	// the same job can carry the same value.
	RetryCount int32 `json:"retry_count"`
	// AtUnixNano is when the record was written, for ordering evidence.
	AtUnixNano int64 `json:"at_unix_nano"`
}

// Writer appends records to one worker's file.
type Writer struct {
	mu sync.Mutex
	f  *os.File
}

// FileName is the file a worker with the given ID writes in dir.
func FileName(dir, workerID string) string {
	return filepath.Join(dir, workerID+".jsonl")
}

// Open creates dir if needed and opens the worker's file for appending.
func Open(dir, workerID string) (*Writer, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("effects: create %s: %w", dir, err)
	}
	f, err := os.OpenFile(FileName(dir, workerID), os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("effects: open: %w", err)
	}
	return &Writer{f: f}, nil
}

// Append writes r as one JSON line in a single write call, then syncs it to
// disk so the record is durable before the worker reports the outcome.
func (w *Writer) Append(r Record) error {
	line, err := json.Marshal(r)
	if err != nil {
		return fmt.Errorf("effects: encode: %w", err)
	}
	line = append(line, '\n')

	w.mu.Lock()
	defer w.mu.Unlock()
	n, err := w.f.Write(line)
	if err != nil {
		return fmt.Errorf("effects: write: %w", err)
	}
	if n != len(line) {
		return fmt.Errorf("effects: short write: %d of %d bytes", n, len(line))
	}
	if err := w.f.Sync(); err != nil {
		return fmt.Errorf("effects: sync: %w", err)
	}
	return nil
}

// Close closes the underlying file.
func (w *Writer) Close() error {
	return w.f.Close()
}

// ReadDir reads every record from every *.jsonl file in dir, ordered by
// AtUnixNano. A line that fails to parse is an error: a torn or interleaved
// record would itself be a bug worth seeing.
func ReadDir(dir string) ([]Record, error) {
	paths, err := filepath.Glob(filepath.Join(dir, "*.jsonl"))
	if err != nil {
		return nil, err
	}
	var out []Record
	for _, p := range paths {
		recs, err := readFile(p)
		if err != nil {
			return nil, err
		}
		out = append(out, recs...)
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].AtUnixNano < out[j].AtUnixNano })
	return out, nil
}

func readFile(path string) ([]Record, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var out []Record
	sc := bufio.NewScanner(f)
	for line := 1; sc.Scan(); line++ {
		var r Record
		if err := json.Unmarshal(sc.Bytes(), &r); err != nil {
			return nil, fmt.Errorf("effects: %s line %d: %w", path, line, err)
		}
		out = append(out, r)
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("effects: read %s: %w", path, err)
	}
	return out, nil
}
