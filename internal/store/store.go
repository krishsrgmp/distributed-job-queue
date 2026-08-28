// Package store provides SQLite-backed persistence for jobs.
package store

import (
	"database/sql"
	"errors"
	"fmt"

	_ "modernc.org/sqlite" // register "sqlite" driver

	pb "job-queue/proto"
)

const schema = `
CREATE TABLE IF NOT EXISTS jobs (
    id          TEXT    PRIMARY KEY,
    payload     BLOB    NOT NULL,
    status      INTEGER NOT NULL DEFAULT 0,
    retry_count INTEGER NOT NULL DEFAULT 0,
    run_after   INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_jobs_status ON jobs (status);
`

// Store is a thin SQLite-backed repository for Job records.
type Store struct {
	db *sql.DB
}

// Open opens (or creates) the SQLite database at path and applies the schema.
func Open(path string) (*Store, error) {
	// busy_timeout makes SQLite wait (up to 5s) for a competing writer to
	// release its lock instead of failing the call immediately with
	// SQLITE_BUSY. Multiple goroutines (workers completing/failing jobs, the
	// heartbeat watchdog) write concurrently and SQLite allows only one
	// writer at a time.
	dsn := fmt.Sprintf("file:%s?_pragma=busy_timeout(5000)", path)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("store: open %q: %w", path, err)
	}

	// A single connection further serialises writers on our side.
	db.SetMaxOpenConns(1)

	if _, err := db.Exec(schema); err != nil {
		return nil, fmt.Errorf("store: apply schema: %w", err)
	}

	return &Store{db: db}, nil
}

// Close releases the underlying database connection.
func (s *Store) Close() error {
	return s.db.Close()
}

// Save inserts a new job row. It is idempotent — a duplicate ID is silently
// ignored (useful when replaying an in-memory queue after a restart).
func (s *Store) Save(job *pb.Job) error {
	const q = `
		INSERT OR IGNORE INTO jobs (id, payload, status, retry_count, run_after)
		VALUES (?, ?, ?, ?, ?)`

	if _, err := s.db.Exec(q, job.Id, job.Payload, int32(job.Status), job.RetryCount, job.RunAfter); err != nil {
		return fmt.Errorf("store: save job %q: %w", job.Id, err)
	}
	return nil
}

// UpdateStatus writes the current status, retry_count, and run_after for an
// existing job.
func (s *Store) UpdateStatus(job *pb.Job) error {
	const q = `UPDATE jobs SET status = ?, retry_count = ?, run_after = ? WHERE id = ?`

	res, err := s.db.Exec(q, int32(job.Status), job.RetryCount, job.RunAfter, job.Id)
	if err != nil {
		return fmt.Errorf("store: update job %q: %w", job.Id, err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return fmt.Errorf("store: update job %q: not found", job.Id)
	}
	return nil
}

// GetByID fetches a single job. Returns (nil, nil) when not found.
func (s *Store) GetByID(id string) (*pb.Job, error) {
	const q = `SELECT id, payload, status, retry_count, run_after FROM jobs WHERE id = ?`

	row := s.db.QueryRow(q, id)
	job, err := scanJob(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("store: get job %q: %w", id, err)
	}
	return job, nil
}

// GetUnfinished returns every job whose status is PENDING or RUNNING,
// ordered by rowid so the original insertion order is preserved.
func (s *Store) GetUnfinished() ([]*pb.Job, error) {
	const q = `
		SELECT id, payload, status, retry_count, run_after
		FROM   jobs
		WHERE  status IN (?, ?)
		ORDER  BY rowid`

	rows, err := s.db.Query(q, int32(pb.JobStatus_PENDING), int32(pb.JobStatus_RUNNING))
	if err != nil {
		return nil, fmt.Errorf("store: get unfinished: %w", err)
	}
	defer rows.Close()

	var jobs []*pb.Job
	for rows.Next() {
		job, err := scanJob(rows)
		if err != nil {
			return nil, fmt.Errorf("store: scan row: %w", err)
		}
		jobs = append(jobs, job)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: iterate rows: %w", err)
	}
	return jobs, nil
}

// scanner is satisfied by both *sql.Row and *sql.Rows.
type scanner interface {
	Scan(dest ...any) error
}

func scanJob(s scanner) (*pb.Job, error) {
	var (
		j      pb.Job
		status int32
	)
	if err := s.Scan(&j.Id, &j.Payload, &status, &j.RetryCount, &j.RunAfter); err != nil {
		return nil, err
	}
	j.Status = pb.JobStatus(status)
	return &j, nil
}
