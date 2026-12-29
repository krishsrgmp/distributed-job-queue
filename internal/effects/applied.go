package effects

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"

	_ "modernc.org/sqlite" // register "sqlite" driver
)

// AppliedFile is the shared store's file name inside the effects directory.
const AppliedFile = "applied.db"

// Applied is the one effect a job is allowed to have, and which execution
// produced it.
type Applied struct {
	JobID       string
	ExecutionID string
	WorkerID    string
	Attempt     int32
	AtUnixNano  int64
}

// AppliedStore is the idempotent side effect: a table shared by every worker
// process, keyed by job id, where only the first write for a job lands.
//
// The per-execution Record exists to show how many times the work ran. This
// store is what makes running it more than once harmless. A late execution,
// even a stale one the coordinator has already fenced off, finds the row
// already there and changes nothing.
//
// The key is the job, not the attempt. A fencing token at the destination
// would only stop an older attempt from writing after a newer one. In the
// worker-pause timeline the stale attempt writes first, so a token check would
// accept it, and then accept the newer attempt as well.
type AppliedStore struct {
	db *sql.DB
}

const appliedSchema = `
CREATE TABLE IF NOT EXISTS applied_effects (
    job_id               TEXT    PRIMARY KEY,
    execution_id         TEXT    NOT NULL,
    worker_id            TEXT    NOT NULL,
    attempt              INTEGER NOT NULL,
    applied_at_unix_nano INTEGER NOT NULL
);`

// OpenApplied opens (creating if needed) the shared store in dir.
//
// The file uses SQLite's default rollback journal, not WAL. Several worker
// processes open it at the same moment on startup, and the store sees about
// one write per job, so WAL's reader concurrency buys nothing here. The
// default synchronous=FULL syncs each applied effect before the worker reports
// the job complete, so killing a process cannot lose it. On macOS a power cut
// still can: SQLite leaves fullfsync off by default, and a plain fsync there does
// not make the drive write its cache out. busy_timeout makes concurrent writers
// wait their turn, for up to 5 s, rather than fail at once.
func OpenApplied(dir string) (*AppliedStore, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("effects: create %s: %w", dir, err)
	}
	path := filepath.Join(dir, AppliedFile)
	db, err := sql.Open("sqlite", fmt.Sprintf("file:%s?_pragma=busy_timeout(5000)", path))
	if err != nil {
		return nil, fmt.Errorf("effects: open %s: %w", path, err)
	}
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(appliedSchema); err != nil {
		db.Close()
		return nil, fmt.Errorf("effects: create applied_effects in %s: %w", path, err)
	}
	return &AppliedStore{db: db}, nil
}

// Apply applies a's effect unless the job already has one. It reports the
// winning row and whether a is it.
//
// The primary key does the deciding. ON CONFLICT DO NOTHING makes the insert
// a no-op for every write after the first, so there is no read-then-write race
// between workers. A loser then reads the winner, which can never change once
// written: the store has no updates or deletes.
func (s *AppliedStore) Apply(a Applied) (winner Applied, won bool, err error) {
	res, err := s.db.Exec(`
		INSERT INTO applied_effects (job_id, execution_id, worker_id, attempt, applied_at_unix_nano)
		VALUES (?, ?, ?, ?, ?)
		ON CONFLICT (job_id) DO NOTHING`,
		a.JobID, a.ExecutionID, a.WorkerID, a.Attempt, a.AtUnixNano)
	if err != nil {
		return Applied{}, false, fmt.Errorf("effects: apply job %s: %w", a.JobID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return Applied{}, false, fmt.Errorf("effects: apply job %s: %w", a.JobID, err)
	}
	if n == 1 {
		return a, true, nil
	}

	winner, err = scanApplied(s.db.QueryRow(`
		SELECT job_id, execution_id, worker_id, attempt, applied_at_unix_nano
		FROM applied_effects WHERE job_id = ?`, a.JobID))
	if err != nil {
		return Applied{}, false, fmt.Errorf("effects: read winner for job %s: %w", a.JobID, err)
	}
	return winner, false, nil
}

// Close closes the store.
func (s *AppliedStore) Close() error {
	return s.db.Close()
}

// ReadApplied returns every applied effect in dir's store, ordered by job id.
// It opens the file read-only, for the chaos harness. A missing file is an
// error: every worker creates it on startup.
func ReadApplied(dir string) ([]Applied, error) {
	path := filepath.Join(dir, AppliedFile)
	if _, err := os.Stat(path); err != nil {
		return nil, fmt.Errorf("effects: %w", err)
	}
	db, err := sql.Open("sqlite", fmt.Sprintf("file:%s?mode=ro&_pragma=busy_timeout(5000)", path))
	if err != nil {
		return nil, fmt.Errorf("effects: open %s: %w", path, err)
	}
	defer db.Close()

	rows, err := db.Query(`
		SELECT job_id, execution_id, worker_id, attempt, applied_at_unix_nano
		FROM applied_effects ORDER BY job_id`)
	if err != nil {
		return nil, fmt.Errorf("effects: read %s: %w", path, err)
	}
	defer rows.Close()

	var out []Applied
	for rows.Next() {
		a, err := scanApplied(rows)
		if err != nil {
			return nil, fmt.Errorf("effects: read %s: %w", path, err)
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

type scanner interface {
	Scan(dest ...any) error
}

func scanApplied(s scanner) (Applied, error) {
	var a Applied
	err := s.Scan(&a.JobID, &a.ExecutionID, &a.WorkerID, &a.Attempt, &a.AtUnixNano)
	return a, err
}
