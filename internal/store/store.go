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
    run_after   INTEGER NOT NULL DEFAULT 0,
    attempt     INTEGER NOT NULL DEFAULT 0,
    idempotency_key TEXT NOT NULL DEFAULT '',
    rescue_count INTEGER NOT NULL DEFAULT 0,
    failure_reason TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_jobs_status ON jobs (status);
`

// addedColumns are columns added to the jobs table after it was first created.
// CREATE TABLE IF NOT EXISTS does nothing to a table that already exists, so
// Open adds any of these an older database is missing. Each definition must
// carry a default, because the existing rows need a value.
var addedColumns = []struct{ name, def string }{
	{"attempt", "INTEGER NOT NULL DEFAULT 0"},
	// No UNIQUE constraint: FSM.Apply already guarantees a key maps to one
	// job, and a constraint that fired here would make persist fatal on every
	// node at once.
	{"idempotency_key", "TEXT NOT NULL DEFAULT ''"},
	{"rescue_count", "INTEGER NOT NULL DEFAULT 0"},
	{"failure_reason", "TEXT NOT NULL DEFAULT ''"},
}

// maxOpenConns bounds the connection pool. WAL mode allows one writer
// alongside many readers; this leaves headroom for concurrent readers without
// letting the pool grow unbounded.
const maxOpenConns = 8

// Store is a thin SQLite-backed repository for Job records.
type Store struct {
	db *sql.DB
}

// Open opens (or creates) the SQLite database at path and applies the schema.
func Open(path string) (*Store, error) {
	// busy_timeout makes SQLite wait (up to 5s) for a competing writer to
	// release its lock instead of failing the call immediately with
	// SQLITE_BUSY.
	//
	// WAL lets readers proceed concurrently with the writer, which matters
	// because writes now come from a single serialised path (the Raft FSM
	// applying entries) while readers — the load-test's read-only handle,
	// operator queries — hit the same file. synchronous=NORMAL is safe under
	// WAL for our durability model: the Raft log, not this file, is the
	// source of truth, so a lost tail here is recovered by replay.
	dsn := fmt.Sprintf("file:%s?_pragma=busy_timeout(5000)"+
		"&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)", path)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("store: open %q: %w", path, err)
	}

	// Raised from 1 now that WAL allows concurrent readers. Writes are still
	// effectively serial (SQLite permits one writer, and the FSM applies
	// entries one at a time), so this buys read concurrency, not write
	// throughput — the per-node ceiling remains SQLite's write speed.
	db.SetMaxOpenConns(maxOpenConns)

	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, fmt.Errorf("store: apply schema: %w", err)
	}
	for _, c := range addedColumns {
		if err := ensureColumn(db, "jobs", c.name, c.def); err != nil {
			db.Close()
			return nil, err
		}
	}

	return &Store{db: db}, nil
}

// ensureColumn adds column name to table if it is not there yet. table, name
// and def come from constants in this file, never from input, which is why
// building the statement by concatenation is safe.
//
// The database is a mirror of the Raft log, so the migration only has to make
// an old file writable again: replay or a snapshot restore then rewrites every
// row with real values.
func ensureColumn(db *sql.DB, table, name, def string) error {
	rows, err := db.Query(`SELECT name FROM pragma_table_info(?)`, table)
	if err != nil {
		return fmt.Errorf("store: read columns of %s: %w", table, err)
	}
	defer rows.Close()
	for rows.Next() {
		var col string
		if err := rows.Scan(&col); err != nil {
			return fmt.Errorf("store: read columns of %s: %w", table, err)
		}
		if col == name {
			return nil
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("store: read columns of %s: %w", table, err)
	}
	rows.Close()

	if _, err := db.Exec(`ALTER TABLE ` + table + ` ADD COLUMN ` + name + ` ` + def); err != nil {
		return fmt.Errorf("store: add column %s.%s: %w", table, name, err)
	}
	return nil
}

// Close releases the underlying database connection.
func (s *Store) Close() error {
	return s.db.Close()
}

// Save inserts a new job row. It is idempotent — a duplicate ID is silently
// ignored (useful when replaying an in-memory queue after a restart).
func (s *Store) Save(job *pb.Job) error {
	const q = `
		INSERT OR IGNORE INTO jobs (id, payload, status, retry_count, run_after, attempt, idempotency_key,
		                            rescue_count, failure_reason)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`

	if _, err := s.db.Exec(q, job.Id, job.Payload, int32(job.Status), job.RetryCount, job.RunAfter, job.Attempt,
		job.IdempotencyKey, job.RescueCount, job.FailureReason); err != nil {
		return fmt.Errorf("store: save job %q: %w", job.Id, err)
	}
	return nil
}

// UpdateStatus writes everything about an existing job that changes after
// submit: status, retry_count, run_after, attempt, rescue_count and
// failure_reason. The payload and idempotency key never change after submit,
// so Save writes them once and this leaves them alone.
func (s *Store) UpdateStatus(job *pb.Job) error {
	const q = `UPDATE jobs SET status = ?, retry_count = ?, run_after = ?, attempt = ?,
		rescue_count = ?, failure_reason = ? WHERE id = ?`

	res, err := s.db.Exec(q, int32(job.Status), job.RetryCount, job.RunAfter, job.Attempt,
		job.RescueCount, job.FailureReason, job.Id)
	if err != nil {
		return fmt.Errorf("store: update job %q: %w", job.Id, err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return fmt.Errorf("store: update job %q: not found", job.Id)
	}
	return nil
}

// ReplaceAll atomically replaces the entire jobs table with the supplied set.
//
// This exists for FSM.Restore. When a node restores a Raft snapshot its
// in-memory state jumps to a different point in history, and the database must
// jump with it — otherwise the file would describe a state the node was never
// in. Doing it in one transaction means a crash mid-restore leaves the old
// contents intact rather than a half-written table.
func (s *Store) ReplaceAll(jobs []*pb.Job) error {
	tx, err := s.db.Begin()
	if err != nil {
		return fmt.Errorf("store: replace all: begin: %w", err)
	}
	defer tx.Rollback() // no-op once committed

	if _, err := tx.Exec(`DELETE FROM jobs`); err != nil {
		return fmt.Errorf("store: replace all: clear: %w", err)
	}

	const q = `
		INSERT INTO jobs (id, payload, status, retry_count, run_after, attempt, idempotency_key,
		                  rescue_count, failure_reason)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`
	stmt, err := tx.Prepare(q)
	if err != nil {
		return fmt.Errorf("store: replace all: prepare: %w", err)
	}
	defer stmt.Close()

	for _, job := range jobs {
		if _, err := stmt.Exec(job.Id, job.Payload, int32(job.Status), job.RetryCount, job.RunAfter, job.Attempt,
			job.IdempotencyKey, job.RescueCount, job.FailureReason); err != nil {
			return fmt.Errorf("store: replace all: insert %q: %w", job.Id, err)
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("store: replace all: commit: %w", err)
	}
	return nil
}

// GetByID fetches a single job. Returns (nil, nil) when not found.
func (s *Store) GetByID(id string) (*pb.Job, error) {
	const q = `SELECT id, payload, status, retry_count, run_after, attempt, idempotency_key,
		rescue_count, failure_reason FROM jobs WHERE id = ?`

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
		SELECT id, payload, status, retry_count, run_after, attempt, idempotency_key,
		       rescue_count, failure_reason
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
	if err := s.Scan(&j.Id, &j.Payload, &status, &j.RetryCount, &j.RunAfter, &j.Attempt, &j.IdempotencyKey,
		&j.RescueCount, &j.FailureReason); err != nil {
		return nil, err
	}
	j.Status = pb.JobStatus(status)
	return &j, nil
}
