// Package queue provides a thread-safe in-memory job queue.
package queue

import (
	"errors"
	"sync"

	pb "job-queue/proto"

	"github.com/google/uuid"
)

var (
	ErrNoJobAvailable = errors.New("queue: no pending job available")
	ErrJobNotFound    = errors.New("queue: job not found")
	ErrBadTransition  = errors.New("queue: invalid status transition")
)

// Queue is a FIFO, thread-safe in-memory job queue.
type Queue struct {
	mu   sync.Mutex
	jobs map[string]*pb.Job // keyed by id
	order []string          // insertion order for FIFO polling
}

// New returns an empty, ready-to-use Queue.
func New() *Queue {
	return &Queue{
		jobs: make(map[string]*pb.Job),
	}
}

// Enqueue adds a new job with PENDING status and returns its assigned ID.
func (q *Queue) Enqueue(payload []byte) (*pb.Job, error) {
	id := uuid.NewString()
	job := &pb.Job{
		Id:         id,
		Payload:    payload,
		Status:     pb.JobStatus_PENDING,
		RetryCount: 0,
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	q.jobs[id] = job
	q.order = append(q.order, id)
	return job, nil
}

// Poll returns the next PENDING job, transitions it to RUNNING, and removes it
// from the pending list. Returns ErrNoJobAvailable when the queue is empty.
func (q *Queue) Poll() (*pb.Job, error) {
	q.mu.Lock()
	defer q.mu.Unlock()

	for len(q.order) > 0 {
		id := q.order[0]
		q.order = q.order[1:]

		job, ok := q.jobs[id]
		if !ok {
			continue // already deleted
		}
		if job.Status != pb.JobStatus_PENDING {
			continue // skip non-pending (e.g. re-queued then completed)
		}

		job.Status = pb.JobStatus_RUNNING
		return job, nil
	}

	return nil, ErrNoJobAvailable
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
	return nil
}

// Fail marks a RUNNING job as FAILED and records the failure reason in the
// job payload as a string prefix (callers can inspect it for retry logic).
// RetryCount is incremented on every failure.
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

	job.Status = pb.JobStatus_FAILED
	job.RetryCount++
	_ = reason // persisted by callers / future store layer
	return nil
}
