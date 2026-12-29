package main

import (
	"database/sql"
	"fmt"
	"time"

	_ "modernc.org/sqlite" // register "sqlite" driver

	"job-queue/internal/effects"
	pb "job-queue/proto"
)

// jobRow is the part of a job's row that shows how it ended and whether it was
// ever dispatched twice.
type jobRow struct {
	status  pb.JobStatus
	attempt int
	retries int
	rescues int
}

// node is one coordinator's database, opened read-only.
type node struct {
	path string
	db   *sql.DB
}

func openNodes(paths []string) ([]node, error) {
	if len(paths) == 0 {
		return nil, fmt.Errorf("--db is empty")
	}
	var nodes []node
	for _, path := range paths {
		db, err := sql.Open("sqlite", fmt.Sprintf("file:%s?mode=ro&_pragma=busy_timeout(5000)", path))
		if err == nil {
			db.SetMaxOpenConns(1)
			nodes = append(nodes, node{path: path, db: db})
			err = db.Ping()
		}
		if err != nil {
			closeNodes(nodes)
			return nil, fmt.Errorf("open %s: %w", path, err)
		}
	}
	return nodes, nil
}

func closeNodes(nodes []node) {
	for _, n := range nodes {
		n.db.Close()
	}
}

func (n node) jobs() (map[string]jobRow, error) {
	rows, err := n.db.Query(`SELECT id, status, attempt, retry_count, rescue_count FROM jobs`)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", n.path, err)
	}
	defer rows.Close()
	out := map[string]jobRow{}
	for rows.Next() {
		var id string
		var r jobRow
		if err := rows.Scan(&id, &r.status, &r.attempt, &r.retries, &r.rescues); err != nil {
			return nil, fmt.Errorf("read %s: %w", n.path, err)
		}
		out[id] = r
	}
	return out, rows.Err()
}

const (
	countAll       = `SELECT COUNT(*) FROM jobs`
	countCompleted = `SELECT COUNT(*) FROM jobs WHERE status = 2` // JobStatus_COMPLETED
)

// waitForCount waits until query, one of the two above, returns want.
func (n node) waitForCount(query string, want int, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		var got int
		if err := n.db.QueryRow(query).Scan(&got); err != nil {
			return fmt.Errorf("read %s: %w", n.path, err)
		}
		if got == want {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%s: %d of %d jobs after %s (%s)", n.path, got, want, timeout, query)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// checkJobs requires every submitted job, and no other, to be COMPLETED on its
// first dispatch.
func checkJobs(ids []string, rows map[string]jobRow) error {
	want := jobRow{status: pb.JobStatus_COMPLETED, attempt: 1}
	bad, example := 0, ""
	for _, id := range ids {
		if got := rows[id]; got != want {
			bad++
			if example == "" {
				example = fmt.Sprintf("job %s is %s with attempt=%d retries=%d rescues=%d",
					id, got.status, got.attempt, got.retries, got.rescues)
				if _, ok := rows[id]; !ok {
					example = fmt.Sprintf("job %s is missing", id)
				}
			}
		}
	}
	if bad > 0 {
		return fmt.Errorf("%d of %d jobs did not end COMPLETED on their first attempt; for example, %s", bad, len(ids), example)
	}
	if len(rows) != len(ids) {
		return fmt.Errorf("%d jobs in the database, but %d were submitted", len(rows), len(ids))
	}
	return nil
}

// checkEffects requires exactly one applied effect for every submitted job, and
// none for any other.
func checkEffects(ids []string, applied []effects.Applied) error {
	count := map[string]int{}
	for _, a := range applied {
		count[a.JobID]++
	}
	for _, id := range ids {
		if count[id] != 1 {
			return fmt.Errorf("job %s has %d applied effects, want 1", id, count[id])
		}
	}
	if len(applied) != len(ids) {
		return fmt.Errorf("%d applied effects for %d jobs", len(applied), len(ids))
	}
	return nil
}
