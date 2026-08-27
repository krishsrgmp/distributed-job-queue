// Package queue provides a thread-safe in-memory job queue.
package queue

import (
	"errors"
	"sync"
	"time"

	pb "job-queue/proto"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
)

var (
	ErrNoJobAvailable = errors.New("queue: no pending job available")
	ErrJobNotFound    = errors.New("queue: job not found")
	ErrBadTransition  = errors.New("queue: invalid status transition")
)

// maxRetries is the number of retries allowed before a job is marked
// PERMANENTLY_FAILED. A job may run at most maxRetries+1 times.
const maxRetries = 3

// Queue is a FIFO, thread-safe in-memory job queue.
type Queue struct {
	mu         sync.Mutex
	jobs       map[string]*pb.Job   // keyed by id
	order      []string             // insertion order for FIFO polling
	heartbeats map[string]time.Time // last heartbeat per RUNNING job id
}

// New returns an empty, ready-to-use Queue.
func New() *Queue {
	return &Queue{
		jobs:       make(map[string]*pb.Job),
		heartbeats: make(map[string]time.Time),
	}
}

// Enqueue adds a new job with PENDING status and returns its assigned ID.
func (q *Queue) Enqueue(payload []byte) (*pb.Job, error) {
	return q.EnqueueDelayed(payload, 0)
}

// EnqueueDelayed adds a new job with PENDING status that only becomes
// eligible for Poll() once runAfter (a unix timestamp in seconds) has
// passed. Passing 0 makes the job immediately eligible.
func (q *Queue) EnqueueDelayed(payload []byte, runAfter int64) (*pb.Job, error) {
	id := uuid.NewString()
	job := &pb.Job{
		Id:         id,
		Payload:    payload,
		Status:     pb.JobStatus_PENDING,
		RetryCount: 0,
		RunAfter:   runAfter,
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	q.jobs[id] = job
	q.order = append(q.order, id)
	return job, nil
}

// EnqueueExisting inserts a pre-constructed job (e.g. replayed from the store)
// into the queue without allocating a new ID. The job's status is used as-is;
// callers should reset RUNNING → PENDING before calling this on restart.
func (q *Queue) EnqueueExisting(job *pb.Job) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	if _, exists := q.jobs[job.Id]; exists {
		return nil // idempotent
	}
	q.jobs[job.Id] = job
	q.order = append(q.order, job.Id)
	return nil
}

// Poll returns the next eligible PENDING job (i.e. RunAfter has passed),
// transitions it to RUNNING, and removes it from the pending list. Jobs
// that are PENDING but not yet eligible are left in place so a later Poll
// can find them once their delay elapses. Returns ErrNoJobAvailable when
// no eligible job exists.
func (q *Queue) Poll() (*pb.Job, error) {
	q.mu.Lock()
	defer q.mu.Unlock()

	now := time.Now().Unix()
	remaining := q.order[:0]
	var found *pb.Job

	for _, id := range q.order {
		if found != nil {
			remaining = append(remaining, id)
			continue
		}

		job, ok := q.jobs[id]
		if !ok {
			continue // already deleted
		}
		if job.Status != pb.JobStatus_PENDING {
			continue // skip non-pending (e.g. re-queued then completed)
		}
		if job.RunAfter > now {
			remaining = append(remaining, id) // not yet eligible; keep scanning
			continue
		}

		job.Status = pb.JobStatus_RUNNING
		q.heartbeats[id] = time.Now()
		found = job
	}

	q.order = remaining
	if found == nil {
		return nil, ErrNoJobAvailable
	}
	return found, nil
}

// Complete marks a RUNNING job as COMPLETED.
// Returns ErrJobNotFound or ErrBadTransition when appropriate.
func (q *Queue) Complete(id string) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	job, ok := q.jobs[id]
	if !ok {
		return ErrJobNotFound
	}
	if job.Status != pb.JobStatus_RUNNING {
		return ErrBadTransition
	}

	job.Status = pb.JobStatus_COMPLETED
	delete(q.heartbeats, id)
	return nil
}

// Get returns a deep copy of the job for reading, or ErrJobNotFound.
func (q *Queue) Get(id string) (*pb.Job, error) {
	q.mu.Lock()
	defer q.mu.Unlock()

	job, ok := q.jobs[id]
	if !ok {
		return nil, ErrJobNotFound
	}
	// Clone so callers cannot mutate internal state. proto.Clone is used
	// rather than a raw struct copy because pb.Job carries internal
	// protobuf state that must not be copied by value.
	return proto.Clone(job).(*pb.Job), nil
}

// Fail marks a RUNNING job as failed and applies exponential backoff.
// RetryCount is incremented on every failure; once it exceeds maxRetries the
// job is marked PERMANENTLY_FAILED (terminal — it is never retried again).
// Otherwise the job goes back to PENDING with RunAfter set to now + 2^n
// seconds (n = the new RetryCount) and is re-added to the scan order, since
// Poll() only considers jobs present in that order.
func (q *Queue) Fail(id, reason string) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	job, ok := q.jobs[id]
	if !ok {
		return ErrJobNotFound
	}
	if job.Status != pb.JobStatus_RUNNING {
		return ErrBadTransition
	}

	delete(q.heartbeats, id)
	job.RetryCount++
	_ = reason // persisted by callers / future store layer

	if job.RetryCount > maxRetries {
		job.Status = pb.JobStatus_PERMANENTLY_FAILED
		return nil
	}

	backoff := int64(1) << uint(job.RetryCount) // 2^retryCount seconds
	job.Status = pb.JobStatus_PENDING
	job.RunAfter = time.Now().Unix() + backoff
	q.order = append(q.order, id)
	return nil
}

// Heartbeat records that the RUNNING job id is still being worked on.
func (q *Queue) Heartbeat(id string) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	job, ok := q.jobs[id]
	if !ok {
		return ErrJobNotFound
	}
	if job.Status != pb.JobStatus_RUNNING {
		return ErrBadTransition
	}

	q.heartbeats[id] = time.Now()
	return nil
}

// StaleRunningJobs returns the ids of RUNNING jobs whose last heartbeat is
// older than timeout (or which have never sent one).
func (q *Queue) StaleRunningJobs(timeout time.Duration) []string {
	q.mu.Lock()
	defer q.mu.Unlock()

	cutoff := time.Now().Add(-timeout)
	var stale []string
	for id, job := range q.jobs {
		if job.Status != pb.JobStatus_RUNNING {
			continue
		}
		last, ok := q.heartbeats[id]
		if !ok || last.Before(cutoff) {
			stale = append(stale, id)
		}
	}
	return stale
}

// RequeueStale returns a RUNNING job that missed its heartbeat deadline back
// to PENDING so it is immediately eligible again. Unlike Fail, this does not
// increment RetryCount — the job itself didn't fail, the worker running it
// did (e.g. it crashed or lost connectivity).
func (q *Queue) RequeueStale(id string) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	job, ok := q.jobs[id]
	if !ok {
		return ErrJobNotFound
	}
	if job.Status != pb.JobStatus_RUNNING {
		return ErrBadTransition
	}

	job.Status = pb.JobStatus_PENDING
	job.RunAfter = time.Now().Unix()
	q.order = append(q.order, id)
	delete(q.heartbeats, id)
	return nil
}
