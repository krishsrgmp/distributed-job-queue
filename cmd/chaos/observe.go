package main

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"os"
	"regexp"
	"strings"
	"time"

	_ "modernc.org/sqlite" // register "sqlite" driver

	pb "job-queue/proto"
)

// Worker log patterns. Every worker line starts with "[<worker-id>] ".
var (
	workerIDRe = regexp.MustCompile(`^\[([0-9a-f]{8})\] `)
	// The attempt is optional so logs from a pre-fencing worker still parse;
	// such an ack records attempt 0, which check 2 reports as unfenced.
	ackRe     = regexp.MustCompile(`worker: coordinator acknowledged completion id=(\S+)(?: attempt=(\d+))?`)
	executeRe = regexp.MustCompile(`worker: executing job id=(\S+)(?: attempt=(\d+))?`)
	// The per-execution record's log line. Together with the executing line
	// before it in the same log (a worker runs one job at a time), it ties an
	// execution id to the attempt it ran under.
	recordRe = regexp.MustCompile(`worker: side effect recorded job id=(\S+) execution=(\S+)`)
	// What a worker logs when its effect did not go in: another execution's was
	// already there, or the store failed.
	alreadyAppliedRe = regexp.MustCompile(`worker: effect already applied job id=(\S+) by execution=`)
	applyErrorRe     = regexp.MustCompile(`worker: ERROR — effect for job id=(\S+) attempt=\d+ not applied`)
)

// findLine returns the 1-based number and text of the first line in path that
// contains every one of the given substrings, or 0 if there is none.
func findLine(path string, subs ...string) (int, string) {
	for i, l := range readLines(path) {
		all := true
		for _, s := range subs {
			if !strings.Contains(l, s) {
				all = false
				break
			}
		}
		if all {
			return i + 1, l
		}
	}
	return 0, ""
}

// linesWith returns every line in path that contains sub, numbered.
func linesWith(path, sub string) []string {
	var out []string
	for i, l := range readLines(path) {
		if strings.Contains(l, sub) {
			out = append(out, fmt.Sprintf("%4d: %s", i+1, l))
		}
	}
	return out
}

// readLines returns a log file's lines; a missing file reads as empty.
func readLines(path string) []string {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	b = bytes.TrimRight(b, "\n")
	if len(b) == 0 {
		return nil
	}
	return strings.Split(string(b), "\n")
}

// linesFrom returns a log's lines after the first n.
func linesFrom(path string, n int) []string {
	lines := readLines(path)
	return lines[min(n, len(lines)):]
}

// workerID returns the 8-hex-digit id a worker prints as its log prefix.
func workerID(p *proc) string {
	for _, l := range readLines(p.log) {
		if m := workerIDRe.FindStringSubmatch(l); m != nil {
			return m[1]
		}
	}
	return ""
}

// workerIdle reports whether a worker's latest log line says it found no job:
// it is back in its poll loop, so it has finished executing and reporting.
func workerIdle(p *proc) bool {
	lines := readLines(p.log)
	for i := len(lines) - 1; i >= 0; i-- {
		if strings.Contains(lines[i], "worker:") {
			return strings.Contains(lines[i], "worker: no job available")
		}
	}
	return false
}

// row is one row of a node's jobs table.
type row struct {
	ID         string
	Payload    []byte
	Status     pb.JobStatus
	RetryCount int32
	RunAfter   int64
	Attempt    int32
	Key        string // the submit idempotency key
	Rescues    int32  // heartbeat rescues
	Reason     string // why the job last failed
}

func (r row) String() string {
	return fmt.Sprintf("%s payload=%q status=%s retry_count=%d run_after=%d attempt=%d key=%s rescues=%d reason=%q",
		r.ID, r.Payload, r.Status, r.RetryCount, r.RunAfter, r.Attempt, r.Key, r.Rescues, r.Reason)
}

// snapshot reads every row of one node's database, sorted by job id.
func snapshot(path string) ([]row, error) {
	db, err := sql.Open("sqlite", fmt.Sprintf("file:%s?mode=ro&_pragma=busy_timeout(5000)", path))
	if err != nil {
		return nil, err
	}
	defer db.Close()

	rows, err := db.Query(`SELECT id, payload, status, retry_count, run_after, attempt, idempotency_key,
		rescue_count, failure_reason FROM jobs ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []row
	for rows.Next() {
		var r row
		var status int32
		if err := rows.Scan(&r.ID, &r.Payload, &status, &r.RetryCount, &r.RunAfter, &r.Attempt, &r.Key,
			&r.Rescues, &r.Reason); err != nil {
			return nil, err
		}
		r.Status = pb.JobStatus(status)
		out = append(out, r)
	}
	return out, rows.Err()
}

func dbPath(root, node string) string {
	return root + "/data/" + node + "/jobs.db"
}

// isTerminal is the harness's definition of done. FAILED is not terminal: it
// means "failed, will be retried".
func isTerminal(s pb.JobStatus) bool {
	return s == pb.JobStatus_COMPLETED || s == pb.JobStatus_PERMANENTLY_FAILED
}

// allTerminal reports whether every submitted job is terminal in rows.
func allTerminal(rows []row, submitted []string) bool {
	byID := make(map[string]pb.JobStatus, len(rows))
	for _, r := range rows {
		byID[r.ID] = r.Status
	}
	for _, id := range submitted {
		s, ok := byID[id]
		if !ok || !isTerminal(s) {
			return false
		}
	}
	return true
}

func equalRows(a, b []row) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].ID != b[i].ID || !bytes.Equal(a[i].Payload, b[i].Payload) ||
			a[i].Status != b[i].Status || a[i].RetryCount != b[i].RetryCount ||
			a[i].RunAfter != b[i].RunAfter || a[i].Attempt != b[i].Attempt || a[i].Key != b[i].Key ||
			a[i].Rescues != b[i].Rescues || a[i].Reason != b[i].Reason {
			return false
		}
	}
	return true
}

// waitFor polls cond every interval until it returns true, the timeout
// passes, or ctx is cancelled. It reports whether cond became true.
func waitFor(ctx context.Context, interval, timeout time.Duration, cond func() bool) (bool, error) {
	deadline := time.Now().Add(timeout)
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		if cond() {
			return true, nil
		}
		if time.Now().After(deadline) {
			return false, nil
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-t.C:
		}
	}
}
