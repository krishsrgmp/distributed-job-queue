// Package fsm implements the replicated state machine behind the coordinator.
//
// It is the only thing that mutates the queue or the database once the
// coordinator is running: worker RPCs are turned into commands, appended to the
// Raft log, and reach the queue here, identically on every node.
//
// Two invariants matter and are easy to break by accident:
//
//   - Apply must be deterministic. It never reads the clock and never generates
//     an id; both arrive on the Command, resolved by the leader before it
//     proposed. Every replica applying log index N must reach the same state.
//
//   - A live node's database matches its FSM exactly. Apply writes SQLite
//     synchronously before returning, and a write that will not succeed takes
//     the process down rather than letting the two drift apart.
//
// One qualification on the second invariant: hashicorp/raft does not persist
// lastApplied, so a restarting node replays every committed entry after its
// newest snapshot back through Apply. During that replay the database still
// holds the previous run's rows and is briefly *ahead* of the rebuilding
// in-memory queue. Replay is convergent — Save is INSERT OR IGNORE and
// UpdateStatus overwrites, so the two agree again once it finishes — and the
// node does not serve traffic until then. The invariant is about a node that is
// up and serving, not one mid-replay.
package fsm

import (
	"fmt"
	"io"
	"log"
	"time"

	"github.com/hashicorp/raft"
	"google.golang.org/protobuf/proto"

	"job-queue/internal/queue"
	"job-queue/internal/store"
	pb "job-queue/proto"
)

// Persist retry policy. SQLite write failures here are usually transient lock
// contention, which busy_timeout already absorbs; these attempts cover the rest.
const (
	persistAttempts = 5
	persistBackoff  = 50 * time.Millisecond
)

// FSM implements raft.FSM over the in-memory queue and its SQLite mirror.
type FSM struct {
	q *queue.Queue
	s *store.Store

	// fatalf ends the process when the database can no longer be kept in sync.
	// It is a field so tests can observe the policy without being killed by it;
	// production always uses log.Fatalf.
	fatalf func(format string, v ...any)
}

// New returns an FSM over q and s. The caller keeps its own reference to q —
// the coordinator reads it directly for the things that bypass Raft entirely
// (heartbeats, the poll pre-check, the stale scan).
func New(q *queue.Queue, s *store.Store) *FSM {
	return &FSM{q: q, s: s, fatalf: log.Fatalf}
}

// Queue exposes the underlying queue for the leader-local reads described above.
func (f *FSM) Queue() *queue.Queue { return f.q }

// Apply executes one log entry. Its return value reaches only the node that
// proposed the entry, via raft.ApplyFuture.Response(); followers discard it.
// That is how PollJob gets its job back on the leader.
//
// Domain errors (ErrNoJobAvailable, ErrJobNotFound, ErrBadTransition,
// ErrStaleAttempt, ErrIdempotencyConflict) are returned as values rather than treated as failures: they
// are deterministic outcomes that every replica computes identically.
func (f *FSM) Apply(l *raft.Log) any {
	var cmd pb.Command
	if err := proto.Unmarshal(l.Data, &cmd); err != nil {
		// Deterministic: every node fails to parse the same bytes, so skipping
		// keeps replicas consistent even though the entry is lost.
		log.Printf("fsm: ERROR — undecodable log entry at index %d: %v", l.Index, err)
		return fmt.Errorf("fsm: decode command: %w", err)
	}

	switch cmd.Type {
	case pb.CommandType_CMD_SUBMIT:
		return f.applySubmit(&cmd)
	case pb.CommandType_CMD_POLL:
		return f.applyPoll(&cmd)
	case pb.CommandType_CMD_COMPLETE:
		return f.applyComplete(&cmd)
	case pb.CommandType_CMD_FAIL:
		return f.applyFail(&cmd)
	case pb.CommandType_CMD_REQUEUE_STALE:
		return f.applyRequeueStale(&cmd)
	default:
		// Reachable only if a newer node proposes a command type this binary
		// does not know. Skipping is deterministic among peers running this
		// build, but it WILL diverge from newer peers that understand it —
		// so command types must only be added in a full cluster upgrade.
		log.Printf("fsm: ERROR — unknown command type %v at index %d", cmd.Type, l.Index)
		return fmt.Errorf("fsm: unknown command type %v", cmd.Type)
	}
}

// SubmitResult is what a CMD_SUBMIT entry returns to the leader. Job is the job
// the submit resolved to, which for a deduplicated submit is the job the first
// submit with that key created, not the one the leader generated an id for.
// The handler must answer with Job.Id.
type SubmitResult struct {
	Job          *pb.Job
	Deduplicated bool
}

// applySubmit creates the job, or resolves a retried submit to the job its
// idempotency key already names. Deduplication happens here, inside Apply,
// rather than as a check on the leader before proposing: a pre-check could not
// see a submit with the same key that is proposed but not yet applied, and two
// such retries would both create a job.
func (f *FSM) applySubmit(cmd *pb.Command) any {
	job, deduplicated, err := f.q.EnqueueIdempotent(cmd.Id, cmd.IdempotencyKey, cmd.Payload, cmd.RunAfter)
	if err != nil {
		return err
	}
	if !deduplicated {
		f.persist("save job "+cmd.Id, func() error { return f.s.Save(job) })
	}
	return &SubmitResult{Job: job, Deduplicated: deduplicated}
}

func (f *FSM) applyPoll(cmd *pb.Command) any {
	job, err := f.q.PollAt(cmd.NowUnix)
	if err != nil {
		return err // ErrNoJobAvailable: nothing was dispatched, nothing to persist
	}
	f.persist("dispatch job "+job.Id, func() error { return f.s.UpdateStatus(job) })
	return job
}

// applyComplete and applyFail check the worker's attempt here, inside Apply,
// against the replicated job, never as a pre-check on the leader. A requeue and
// a fresh dispatch can commit between a pre-check and this entry, and then the
// pre-check would have approved a lease that is already dead.
func (f *FSM) applyComplete(cmd *pb.Command) any {
	if err := f.q.Complete(cmd.Id, cmd.Attempt); err != nil {
		return err
	}
	// Read the job back rather than persisting a hand-built one. The old
	// coordinator wrote &pb.Job{Id, Status: COMPLETED}, silently zeroing
	// retry_count and run_after in the database.
	job, err := f.q.Get(cmd.Id)
	if err != nil {
		return err
	}
	f.persist("complete job "+cmd.Id, func() error { return f.s.UpdateStatus(job) })
	return job
}

func (f *FSM) applyFail(cmd *pb.Command) any {
	if err := f.q.FailAt(cmd.Id, cmd.Attempt, cmd.Reason, cmd.NowUnix); err != nil {
		return err
	}
	job, err := f.q.Get(cmd.Id)
	if err != nil {
		return err
	}
	f.persist("fail job "+cmd.Id, func() error { return f.s.UpdateStatus(job) })
	return job
}

// RequeueResult is what a CMD_REQUEUE_STALE entry returns to the leader: which
// of the requested jobs went back to PENDING, and which reached the rescue
// cap and were marked PERMANENTLY_FAILED instead.
type RequeueResult struct {
	Requeued []string
	Failed   []string
}

// applyRequeueStale may act on fewer jobs than requested: a job can be
// completed by its worker between the leader's stale scan and this entry being
// applied. That is expected, and skipping it is deterministic because the
// queue state is identical on every replica.
func (f *FSM) applyRequeueStale(cmd *pb.Command) any {
	res := &RequeueResult{Requeued: []string{}, Failed: []string{}}
	for _, id := range cmd.Ids {
		if err := f.q.RequeueStaleAt(id, cmd.NowUnix); err != nil {
			continue
		}
		job, err := f.q.Get(id)
		if err != nil {
			continue
		}
		f.persist("requeue job "+id, func() error { return f.s.UpdateStatus(job) })
		if job.Status == pb.JobStatus_PERMANENTLY_FAILED {
			res.Failed = append(res.Failed, id)
		} else {
			res.Requeued = append(res.Requeued, id)
		}
	}
	return res
}

// persist runs a database write that must not be allowed to fail silently.
//
// There is no way to both report the failure and stay consistent: Raft has
// already committed the entry, the in-memory mutation has already happened, and
// the other replicas have probably succeeded. Returning an error would leave
// this node's database permanently behind its own FSM. So after bounded
// retries the process exits — quorum survives on the remaining two nodes, and
// this one rebuilds from the log on restart.
func (f *FSM) persist(op string, write func() error) {
	var err error
	for attempt := 1; attempt <= persistAttempts; attempt++ {
		if err = write(); err == nil {
			if attempt > 1 {
				log.Printf("fsm: %s succeeded on attempt %d", op, attempt)
			}
			return
		}
		log.Printf("fsm: WARNING — %s failed (attempt %d/%d): %v", op, attempt, persistAttempts, err)
		if attempt < persistAttempts {
			time.Sleep(persistBackoff * time.Duration(attempt))
		}
	}
	f.fatalf("fsm: FATAL — %s failed after %d attempts (%v); this node's database "+
		"can no longer be kept in sync with its FSM, exiting so the cluster stays consistent",
		op, persistAttempts, err)
}

// Snapshot captures the replicated state. Export copies under the queue lock
// and marshalling happens here, before Persist runs, so the (potentially slow)
// write to the sink never blocks Apply.
func (f *FSM) Snapshot() (raft.FSMSnapshot, error) {
	jobs, order := f.q.Export()
	data, err := proto.Marshal(&pb.QueueSnapshot{Jobs: jobs, Order: order})
	if err != nil {
		return nil, fmt.Errorf("fsm: marshal snapshot: %w", err)
	}
	return &snapshot{data: data}, nil
}

// Restore replaces all state with a snapshot's contents.
//
// It rewrites the database too. A node restoring a snapshot jumps to a
// different point in history, and if the mirror were left alone it would
// describe a state this node was never in — breaking the invariant that a live
// node's database matches its FSM.
func (f *FSM) Restore(rc io.ReadCloser) error {
	defer rc.Close()

	data, err := io.ReadAll(rc)
	if err != nil {
		return fmt.Errorf("fsm: read snapshot: %w", err)
	}

	var snap pb.QueueSnapshot
	if err := proto.Unmarshal(data, &snap); err != nil {
		return fmt.Errorf("fsm: decode snapshot: %w", err)
	}

	f.q.Import(snap.Jobs, snap.Order)

	if err := f.s.ReplaceAll(snap.Jobs); err != nil {
		return fmt.Errorf("fsm: rewrite database from snapshot: %w", err)
	}

	log.Printf("fsm: restored %d job(s) from snapshot", len(snap.Jobs))
	return nil
}

// snapshot is a already-serialised QueueSnapshot waiting to be written out.
type snapshot struct{ data []byte }

func (s *snapshot) Persist(sink raft.SnapshotSink) error {
	if _, err := sink.Write(s.data); err != nil {
		sink.Cancel()
		return fmt.Errorf("fsm: write snapshot: %w", err)
	}
	return sink.Close()
}

func (s *snapshot) Release() {}
