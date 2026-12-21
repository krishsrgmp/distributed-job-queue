// Package queue provides a thread-safe in-memory job queue.
package queue

import (
	"bytes"
	"errors"
	"fmt"
	"sort"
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

	// ErrStaleAttempt rejects a report from a dispatch that is no longer the
	// job's current one: the job has since been dispatched again, so the
	// caller's lease is superseded. It is returned wrapped with the job's
	// current attempt; match it with errors.Is.
	ErrStaleAttempt = errors.New("queue: stale attempt")

	// ErrIdempotencyConflict rejects a submit whose idempotency key already
	// belongs to a job with a different payload: one key used for two logical
	// jobs, which is a client bug. Returning the old job instead would quietly
	// drop the new request. It is returned wrapped; match it with errors.Is.
	ErrIdempotencyConflict = errors.New("queue: idempotency key reused with a different payload")
)

// staleAttempt builds the ErrStaleAttempt error for a job. The message depends
// only on replicated values, so every replica returns the same error.
func staleAttempt(job *pb.Job, attempt int32) error {
	return fmt.Errorf("%w: attempt %d superseded, job is on attempt %d", ErrStaleAttempt, attempt, job.Attempt)
}

// maxRetries is the number of retries allowed before a job is marked
// PERMANENTLY_FAILED. A job may run at most maxRetries+1 times.
const maxRetries = 3

// MaxRescues is how many heartbeat rescues a job can take: the rescue that
// brings RescueCount to MaxRescues marks the job PERMANENTLY_FAILED instead of
// requeueing it. Without a cap, a job that crashes every worker that runs it
// (a poison pill) would be rescued and redispatched forever.
//
// Together with maxRetries this bounds dispatches: every dispatch ends in a
// completion, a reported failure or a rescue, and a job ends on its 4th
// failure or its 3rd rescue, so it is dispatched at most 3 + 2 + 1 = 6 times.
//
// It is part of the replicated state machine's rules, like maxRetries:
// changing it is a full-cluster upgrade, never a rolling one, or replicas
// would disagree about which rescue ends a job.
const MaxRescues = 3

// Queue is a FIFO, thread-safe in-memory job queue.
//
// jobs and order are replicated state: every mutation reaches them through a
// Raft log entry, so they must evolve identically on every node. The methods
// that mutate them therefore come in two forms — an "At" variant taking an
// explicit unix timestamp (and, for enqueue, an explicit id), which is what the
// FSM calls, and a convenience wrapper that reads the clock / generates an id
// itself. Only a leader may call the wrappers, and only before proposing.
//
// Every job carries a fencing token, Attempt, incremented on each dispatch in
// PollAt. Complete, FailAt and Heartbeat take the attempt the caller was
// dispatched with and act only while the job is RUNNING on that same attempt,
// so a worker whose job was reclaimed and handed to someone else can no longer
// change it. The increment and the checks read only replicated job state, so
// every replica agrees on them.
//
// keys indexes jobs by their submit idempotency key. It is derived from jobs
// (each job carries its key), so it is not snapshotted: Import rebuilds it.
//
// heartbeats is NOT replicated. It is leader-local liveness state, deliberately
// kept out of the Raft log and out of snapshots because heartbeats are
// high-volume and ephemeral. A node that gains leadership calls ResetHeartbeats
// to give every RUNNING job a fresh deadline.
type Queue struct {
	mu         sync.Mutex
	jobs       map[string]*pb.Job   // replicated: keyed by id
	order      []string             // replicated: insertion order for FIFO polling
	keys       map[string]string    // derived from jobs: idempotency key -> job id
	heartbeats map[string]time.Time // local only: last heartbeat per RUNNING job id
}

// New returns an empty, ready-to-use Queue.
func New() *Queue {
	return &Queue{
		jobs:       make(map[string]*pb.Job),
		keys:       make(map[string]string),
		heartbeats: make(map[string]time.Time),
	}
}

// Enqueue adds a new job with PENDING status and returns its assigned ID.
// Convenience wrapper — generates the id. See EnqueueWithID.
func (q *Queue) Enqueue(payload []byte) (*pb.Job, error) {
	return q.EnqueueDelayed(payload, 0)
}

// EnqueueDelayed adds a new job with PENDING status that only becomes
// eligible for Poll() once runAfter (a unix timestamp in seconds) has
// passed. Passing 0 makes the job immediately eligible.
// Convenience wrapper — generates the id. See EnqueueWithID.
func (q *Queue) EnqueueDelayed(payload []byte, runAfter int64) (*pb.Job, error) {
	return q.EnqueueWithID(uuid.NewString(), payload, runAfter)
}

// EnqueueWithID adds a new PENDING job under a caller-supplied id. The id must
// be generated by the leader before the command is proposed — generating it
// here would make the state machine non-deterministic, since each node would
// invent a different one for the same log entry.
//
// It returns a clone; the caller never holds a pointer into queue state.
func (q *Queue) EnqueueWithID(id string, payload []byte, runAfter int64) (*pb.Job, error) {
	job, _, err := q.EnqueueIdempotent(id, "", payload, runAfter)
	return job, err
}

// EnqueueIdempotent is EnqueueWithID with an optional client idempotency key.
//
// With an empty key it always creates the job. With a key that no job has
// yet, it creates the job and records the key. With a key that already
// belongs to a job:
//
//   - same payload: nothing is created, and it returns a clone of the
//     existing job with deduplicated = true. This is a client retrying a
//     submit whose first attempt did commit. id, generated fresh by the
//     leader for this retry, goes unused.
//   - different payload: ErrIdempotencyConflict (wrapped), nothing created.
//
// run_after is deliberately not compared. The job's RunAfter is rewritten by
// backoff (FailAt) and by a heartbeat rescue (RequeueStaleAt), so it no longer
// holds what the client sent, and comparing it would reject a genuine retry
// that arrives after the job has failed once.
//
// The decision reads only replicated state (the jobs, and the key index
// derived from them) and the command's own fields, so every replica makes the
// same one. Two submits racing with the same key are ordered by the log: the
// first creates the job and the second is deduplicated, on every node.
func (q *Queue) EnqueueIdempotent(id, key string, payload []byte, runAfter int64) (job *pb.Job, deduplicated bool, err error) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if key != "" {
		if existingID, ok := q.keys[key]; ok {
			existing := q.jobs[existingID]
			if !bytes.Equal(existing.Payload, payload) {
				return nil, false, fmt.Errorf("%w: key %q belongs to job %s", ErrIdempotencyConflict, key, existingID)
			}
			return proto.Clone(existing).(*pb.Job), true, nil
		}
	}

	job = &pb.Job{
		Id:             id,
		Payload:        payload,
		Status:         pb.JobStatus_PENDING,
		RetryCount:     0,
		RunAfter:       runAfter,
		IdempotencyKey: key,
	}
	q.jobs[id] = job
	q.order = append(q.order, id)
	if key != "" {
		q.keys[key] = id
	}
	return proto.Clone(job).(*pb.Job), false, nil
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
	if job.IdempotencyKey != "" {
		q.keys[job.IdempotencyKey] = job.Id
	}
	return nil
}

// Poll returns the next eligible PENDING job (i.e. RunAfter has passed),
// transitions it to RUNNING, and removes it from the pending list. Jobs
// that are PENDING but not yet eligible are left in place so a later Poll
// can find them once their delay elapses. Returns ErrNoJobAvailable when
// no eligible job exists.
// Convenience wrapper — reads the clock. See PollAt.
func (q *Queue) Poll() (*pb.Job, error) {
	return q.PollAt(time.Now().Unix())
}

// PollAt is Poll against a caller-supplied unix timestamp. The timestamp
// decides which delayed jobs are eligible, so it must come from the leader and
// travel in the log entry — if each node read its own clock, two nodes could
// disagree about eligibility and dispatch different jobs for the same index.
//
// It returns a clone. Returning the internal pointer would let the gRPC layer
// and the FSM share a mutable *pb.Job.
func (q *Queue) PollAt(now int64) (*pb.Job, error) {
	q.mu.Lock()
	defer q.mu.Unlock()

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
		// Every dispatch is a new lease. The new token is derived from the
		// replicated job alone (old attempt + 1), and every replica applies the
		// same polls in the same order, so they all hand out the same number.
		// The leader could not pick it before proposing anyway: which job this
		// poll dispatches is only known here.
		job.Attempt++
		// Local wall clock, not `now`: the heartbeat map is unreplicated
		// liveness state compared against time.Now() by StaleRunningJobs, and
		// on a node replaying old log entries `now` would be far in the past.
		q.heartbeats[id] = time.Now()
		found = job
	}

	q.order = remaining
	if found == nil {
		return nil, ErrNoJobAvailable
	}
	return proto.Clone(found).(*pb.Job), nil
}

// HasEligible reports whether PollAt(now) would return a job, without mutating
// anything. The coordinator uses it to avoid proposing a Raft entry for every
// poll from an idle worker. It is advisory: a true result can go stale before
// the command is applied, which just means Apply returns ErrNoJobAvailable.
func (q *Queue) HasEligible(now int64) bool {
	q.mu.Lock()
	defer q.mu.Unlock()

	for _, id := range q.order {
		job, ok := q.jobs[id]
		if !ok {
			continue
		}
		if job.Status == pb.JobStatus_PENDING && job.RunAfter <= now {
			return true
		}
	}
	return false
}

// Complete marks a RUNNING job as COMPLETED on behalf of the given attempt.
//
//   - A different attempt returns ErrStaleAttempt (wrapped), job unchanged.
//   - The same attempt on a job that is already COMPLETED returns nil and
//     changes nothing. Only this attempt's own completion could have set that
//     state, so this is a retry after a lost response.
//   - The same attempt on any other non-RUNNING job (for example PENDING after
//     the watchdog reclaimed it) returns ErrBadTransition.
//
// It also returns ErrJobNotFound for an unknown id.
func (q *Queue) Complete(id string, attempt int32) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	job, ok := q.jobs[id]
	if !ok {
		return ErrJobNotFound
	}
	if job.Attempt != attempt {
		return staleAttempt(job, attempt)
	}
	if job.Status == pb.JobStatus_COMPLETED {
		return nil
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
// Poll() only considers jobs present in that order. The worker's reason is
// kept in FailureReason.
// Convenience wrapper — reads the clock. See FailAt.
func (q *Queue) Fail(id string, attempt int32, reason string) error {
	return q.FailAt(id, attempt, reason, time.Now().Unix())
}

// FailAt is Fail against a caller-supplied unix timestamp, which becomes the
// base for the backoff deadline. The timestamp must come from the leader so
// every node computes the same RunAfter.
//
// Like Complete, it acts only for the job's current attempt: a different
// attempt returns ErrStaleAttempt (wrapped) and leaves the job unchanged, so a
// reclaimed worker cannot push a job that is running elsewhere into backoff.
// Unlike Complete there is no idempotent case: after a failure the job is
// PENDING on the same attempt, which looks exactly like a job the watchdog
// reclaimed, so a repeated FailJob gets ErrBadTransition.
func (q *Queue) FailAt(id string, attempt int32, reason string, now int64) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	job, ok := q.jobs[id]
	if !ok {
		return ErrJobNotFound
	}
	if job.Attempt != attempt {
		return staleAttempt(job, attempt)
	}
	if job.Status != pb.JobStatus_RUNNING {
		return ErrBadTransition
	}

	delete(q.heartbeats, id)
	job.RetryCount++
	job.FailureReason = reason

	if job.RetryCount > maxRetries {
		job.Status = pb.JobStatus_PERMANENTLY_FAILED
		return nil
	}

	backoff := int64(1) << uint(job.RetryCount) // 2^retryCount seconds
	job.Status = pb.JobStatus_PENDING
	job.RunAfter = now + backoff
	q.order = append(q.order, id)
	return nil
}

// Heartbeat records that the RUNNING job id is still being worked on by the
// given attempt. A heartbeat from any other attempt returns ErrStaleAttempt
// (wrapped) and does not refresh the deadline: otherwise a reclaimed worker
// could keep a re-dispatched job looking alive on behalf of the worker that
// now holds it.
func (q *Queue) Heartbeat(id string, attempt int32) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	job, ok := q.jobs[id]
	if !ok {
		return ErrJobNotFound
	}
	if job.Attempt != attempt {
		return staleAttempt(job, attempt)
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
// did (e.g. it crashed or lost connectivity). Attempt is left alone too: the
// reclaimed lease is dead because the job is no longer RUNNING, and the next
// dispatch issues a new attempt.
//
// It does count the rescue, in RescueCount. The rescue that reaches
// MaxRescues marks the job PERMANENTLY_FAILED, with a FailureReason saying
// so, instead of requeueing it. Callers tell the two outcomes apart by the
// job's status afterwards.
// Convenience wrapper — reads the clock. See RequeueStaleAt.
func (q *Queue) RequeueStale(id string) error {
	return q.RequeueStaleAt(id, time.Now().Unix())
}

// RequeueStaleAt is RequeueStale against a caller-supplied unix timestamp.
// Note that the stale *set* is chosen by the leader from its local heartbeat
// map (see StaleRunningJobs); only the resulting ids and timestamp are
// replicated, since followers have no meaningful heartbeat data of their own.
func (q *Queue) RequeueStaleAt(id string, now int64) error {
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
	job.RescueCount++
	if job.RescueCount >= MaxRescues {
		// Built only from replicated values, so every replica stores the same
		// reason byte for byte. It counts rescues, not workers: one worker can
		// lose the same job more than once. The text is replicated state, so
		// changing it is a full-cluster upgrade.
		job.Status = pb.JobStatus_PERMANENTLY_FAILED
		job.FailureReason = fmt.Sprintf("abandoned: rescued %d times with no heartbeat (last attempt %d)",
			job.RescueCount, job.Attempt)
		return nil
	}

	job.Status = pb.JobStatus_PENDING
	job.RunAfter = now
	q.order = append(q.order, id)
	return nil
}

// ResetHeartbeats stamps every RUNNING job with now. A node calls this when it
// gains leadership: heartbeats are not replicated, so a fresh leader has no
// record of which workers are alive and would otherwise reclaim every running
// job on its first watchdog tick. Resetting gives each worker one full
// heartbeatTimeout window to check in.
func (q *Queue) ResetHeartbeats(now time.Time) int {
	q.mu.Lock()
	defer q.mu.Unlock()

	n := 0
	for id, job := range q.jobs {
		if job.Status == pb.JobStatus_RUNNING {
			q.heartbeats[id] = now
			n++
		}
	}
	return n
}

// Export returns a deep copy of the replicated state for snapshotting: every
// job sorted by id, plus the scan order. Sorting matters — map iteration order
// is random, and an unsorted export would make two nodes produce different
// snapshot bytes for identical state.
func (q *Queue) Export() ([]*pb.Job, []string) {
	q.mu.Lock()
	defer q.mu.Unlock()

	jobs := make([]*pb.Job, 0, len(q.jobs))
	for _, job := range q.jobs {
		jobs = append(jobs, proto.Clone(job).(*pb.Job))
	}
	sort.Slice(jobs, func(i, j int) bool { return jobs[i].Id < jobs[j].Id })

	order := make([]string, len(q.order))
	copy(order, q.order)
	return jobs, order
}

// Import replaces all replicated state with the supplied snapshot, discarding
// whatever was there. Heartbeats are cleared rather than restored: they are
// local state, and a node restoring a snapshot has no claim about liveness.
// The idempotency key index is rebuilt from the jobs' own keys, so a node that
// catches up from a snapshot still deduplicates a retried submit.
func (q *Queue) Import(jobs []*pb.Job, order []string) {
	q.mu.Lock()
	defer q.mu.Unlock()

	q.jobs = make(map[string]*pb.Job, len(jobs))
	q.keys = make(map[string]string)
	for _, job := range jobs {
		q.jobs[job.Id] = proto.Clone(job).(*pb.Job)
		if job.IdempotencyKey != "" {
			q.keys[job.IdempotencyKey] = job.Id
		}
	}
	q.order = make([]string, len(order))
	copy(q.order, order)
	q.heartbeats = make(map[string]time.Time)
}
