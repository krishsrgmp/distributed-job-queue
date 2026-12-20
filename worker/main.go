// Command worker polls the coordinator cluster for jobs and runs them.
//
// It is pointed at all three coordinators rather than one: only the leader
// accepts requests, and which node that is changes over the cluster's life.
// internal/client handles following the leader; the logic here is unchanged
// from the single-coordinator version apart from going through that handle.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"job-queue/internal/client"
	"job-queue/internal/effects"
	pb "job-queue/proto"

	"github.com/google/uuid"
)

const (
	idleWait          = 2 * time.Second
	heartbeatInterval = 2 * time.Second

	// completionTimeout bounds how long the worker keeps trying to report an
	// outcome. Generous on purpose: giving up means the job is orphaned until
	// the watchdog reclaims it and someone repeats the work.
	completionTimeout = 30 * time.Second
)

var errQueueEmpty = errors.New("queue empty")

// config holds the knobs that shape a simulated job. Defaults match the
// values the worker has always used; the chaos harness overrides them.
type config struct {
	workerID    string
	failureRate float64
	workMin     time.Duration
	workMax     time.Duration
	effects     *effects.Writer       // per-execution records, one per run
	applied     *effects.AppliedStore // the job's effect, at most one per job
}

func main() {
	coordinators := flag.String("coordinators", "127.0.0.1:50051,127.0.0.1:50052,127.0.0.1:50053",
		"comma-separated coordinator gRPC addresses; any one is enough to find the leader")
	failureRate := flag.Float64("failure-rate", 0.10, "probability in [0,1] that a simulated job fails")
	workMin := flag.Duration("work-min", 1*time.Second, "shortest simulated job duration")
	workMax := flag.Duration("work-max", 3*time.Second, "longest simulated job duration")
	effectsDir := flag.String("effects-dir", "data/effects",
		"directory for this worker's execution records (<worker-id>.jsonl) and the shared applied-effect store ("+effects.AppliedFile+")")
	flag.Parse()

	workerID := uuid.NewString()[:8]
	log.SetPrefix(fmt.Sprintf("[%s] ", workerID))

	if *failureRate < 0 || *failureRate > 1 {
		log.Fatalf("worker: --failure-rate must be in [0,1], got %v", *failureRate)
	}
	if *workMin < 0 || *workMax < *workMin {
		log.Fatalf("worker: need 0 <= --work-min <= --work-max, got %s and %s", *workMin, *workMax)
	}

	ew, err := effects.Open(*effectsDir, workerID)
	if err != nil {
		log.Fatalf("worker: %v", err)
	}
	defer ew.Close()

	as, err := effects.OpenApplied(*effectsDir)
	if err != nil {
		log.Fatalf("worker: %v", err)
	}
	defer as.Close()

	cfg := config{
		workerID:    workerID,
		failureRate: *failureRate,
		workMin:     *workMin,
		workMax:     *workMax,
		effects:     ew,
		applied:     as,
	}

	addrs := splitAddrs(*coordinators)
	c, err := client.New(addrs)
	if err != nil {
		log.Fatalf("worker: %v", err)
	}
	defer c.Close()
	log.Printf("worker: coordinators %s", strings.Join(addrs, ", "))
	log.Printf("worker: failure-rate=%v work=%s-%s effects=%s",
		cfg.failureRate, cfg.workMin, cfg.workMax, effects.FileName(*effectsDir, workerID))

	for {
		job, err := poll(c)
		if err != nil {
			// No work available — back off and retry.
			log.Printf("worker: no job available, waiting %s", idleWait)
			time.Sleep(idleWait)
			continue
		}

		execute(c, cfg, job)
	}
}

func splitAddrs(spec string) []string {
	var addrs []string
	for _, a := range strings.Split(spec, ",") {
		if a = strings.TrimSpace(a); a != "" {
			addrs = append(addrs, a)
		}
	}
	return addrs
}

// poll asks the leader for a job, returning errQueueEmpty when there is none.
func poll(c *client.Client) (*pb.Job, error) {
	var job *pb.Job
	err := c.Call(context.Background(), "PollJob", func(ctx context.Context, cl pb.JobQueueClient) error {
		resp, err := cl.PollJob(ctx, &pb.PollJobRequest{})
		if err != nil {
			return err
		}
		job = resp.Job
		return nil
	})
	if err != nil {
		if isNotFound(err) {
			return nil, errQueueEmpty
		}
		log.Printf("worker: PollJob error: %v", err)
		return nil, err
	}

	log.Printf("worker: received job id=%s payload=%q retries=%d attempt=%d", job.Id, job.Payload, job.RetryCount, job.Attempt)
	return job, nil
}

// execute simulates running a job, records the side effect, then reports the
// outcome.
//
// The job is a lease on (id, attempt). If the coordinator turns a heartbeat
// away for good, the lease is gone (the job was reclaimed and may already be
// running elsewhere), so the worker stops the work and drops the job without
// recording or reporting anything.
//
// That only interrupts the work itself. Once the work has finished, the worker
// records and reports no matter what, even if a rejection arrives at the same
// moment. Checking for revocation just before the side effect would not close
// the gap anyway, since the lease can be revoked a microsecond after any check.
// A late report is safe because the coordinator fences it by attempt.
func execute(c *client.Client, cfg config, job *pb.Job) {
	duration := workDuration(cfg.workMin, cfg.workMax)
	log.Printf("worker: executing job id=%s attempt=%d (simulated work for %s)",
		job.Id, job.Attempt, duration.Round(time.Millisecond))

	stopHeartbeat := make(chan struct{})
	lost := make(chan error, 1)
	go sendHeartbeats(c, job.Id, job.Attempt, stopHeartbeat, lost)

	workDone := time.Now().Add(duration)
	work := time.NewTimer(duration)
	select {
	case <-work.C:
	case err := <-lost:
		// After a long SIGSTOP both can be ready at once, and select picks at
		// random. Go by the clock: if the work time has elapsed, the work is
		// finished and the rejection came too late to stop it.
		if time.Now().Before(workDone) {
			work.Stop()
			close(stopHeartbeat)
			log.Printf("worker: abandoning job id=%s attempt=%d: heartbeat rejected: %v", job.Id, job.Attempt, err)
			return
		}
	}
	close(stopHeartbeat)

	failed := rand.Float64() < cfg.failureRate
	outcome := effects.OutcomeSuccess
	if failed {
		outcome = effects.OutcomeFailure
	}

	// The per-execution record: one per run, after the work and before the
	// coordinator hears about it. It is deliberately not deduplicated, so the
	// harness can see every time the work ran. The job's actual effect is
	// applied separately below, and that one is idempotent.
	rec := effects.Record{
		JobID:       job.Id,
		WorkerID:    cfg.workerID,
		ExecutionID: uuid.NewString(),
		Outcome:     outcome,
		RetryCount:  job.RetryCount,
		AtUnixNano:  time.Now().UnixNano(),
	}
	if err := cfg.effects.Append(rec); err != nil {
		// Still report the outcome: the coordinator's view should not depend
		// on the record. A missing record shows up in the harness's
		// side-effect check, which is where it belongs.
		log.Printf("worker: ERROR — side-effect record for job id=%s not written: %v", job.Id, err)
	} else {
		log.Printf("worker: side effect recorded job id=%s execution=%s outcome=%s retries=%d",
			job.Id, rec.ExecutionID, rec.Outcome, rec.RetryCount)
	}

	if failed {
		reason := "simulated random failure"
		log.Printf("worker: job id=%s FAILED — reason: %s", job.Id, reason)
		failJob(c, job.Id, job.Attempt, reason)
		return
	}

	// Apply the job's effect, first write wins. This runs even for a lease we
	// may already have lost: it is safe, because a second write for the job is
	// a no-op, and the coordinator fences our report separately.
	//
	// Completion is reported only once the effect is in the store, whether we
	// wrote it or found it, so a COMPLETED job always has its effect. If the
	// store can't be reached, report a failure instead: the job is retried,
	// and the retry is harmless for the same reason.
	winner, won, err := cfg.applied.Apply(effects.Applied{
		JobID:       job.Id,
		ExecutionID: rec.ExecutionID,
		WorkerID:    cfg.workerID,
		Attempt:     job.Attempt,
		AtUnixNano:  time.Now().UnixNano(),
	})
	if err != nil {
		log.Printf("worker: ERROR — effect for job id=%s attempt=%d not applied: %v", job.Id, job.Attempt, err)
		failJob(c, job.Id, job.Attempt, fmt.Sprintf("effect store: %v", err))
		return
	}
	if won {
		log.Printf("worker: effect applied job id=%s attempt=%d execution=%s", job.Id, job.Attempt, rec.ExecutionID)
	} else {
		log.Printf("worker: effect already applied job id=%s by execution=%s (worker %s, attempt %d); not applied again",
			job.Id, winner.ExecutionID, winner.WorkerID, winner.Attempt)
	}

	log.Printf("worker: job id=%s completed successfully", job.Id)
	completeJob(c, job.Id, job.Attempt)
}

// sendHeartbeats notifies the leader that job id is still being worked on.
//
// Heartbeats are deliberately best-effort. They are not replicated, so after a
// failover the new leader has none — it grants every running job a fresh
// window, and the next tick of this loop re-establishes liveness. Transient
// failures (no leader yet, a node down, a leader still catching up) are logged
// and retried on the next tick.
//
// A definitive rejection is different: the job is no longer RUNNING on this
// attempt. The error goes to lost, which is buffered so the send never blocks,
// and heartbeating stops.
func sendHeartbeats(c *client.Client, id string, attempt int32, stop <-chan struct{}, lost chan<- error) {
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			err := c.Call(context.Background(), "SendHeartbeat", func(ctx context.Context, cl pb.JobQueueClient) error {
				_, err := cl.SendHeartbeat(ctx, &pb.SendHeartbeatRequest{Id: id, Attempt: attempt})
				return err
			})
			if err == nil {
				continue
			}
			if alreadyResolved(err) {
				log.Printf("worker: heartbeat for id=%s attempt=%d rejected, lease lost: %v", id, attempt, err)
				lost <- err
				return
			}
			log.Printf("worker: SendHeartbeat error for id=%s attempt=%d: %v", id, attempt, err)
		}
	}
}

// completeJob reports success, retrying across leadership changes.
func completeJob(c *client.Client, id string, attempt int32) {
	ctx, cancel := context.WithTimeout(context.Background(), completionTimeout)
	defer cancel()

	err := c.Call(ctx, "CompleteJob", func(ctx context.Context, cl pb.JobQueueClient) error {
		_, err := cl.CompleteJob(ctx, &pb.CompleteJobRequest{Id: id, Attempt: attempt})
		return err
	})
	if err != nil {
		if alreadyResolved(err) {
			// The watchdog reclaimed the job while we were working: it is
			// PENDING again, or already running on a newer attempt. Either way
			// the lease is no longer ours and there is nothing to report. (A
			// retry after our own completion committed is not this case: the
			// coordinator answers that with success.)
			log.Printf("worker: job id=%s attempt=%d was already resolved by the cluster: %v", id, attempt, err)
			return
		}
		log.Printf("worker: CompleteJob error for id=%s attempt=%d: %v", id, attempt, err)
		return
	}
	log.Printf("worker: coordinator acknowledged completion id=%s attempt=%d", id, attempt)
}

// failJob reports a failed attempt, retrying across leadership changes.
func failJob(c *client.Client, id string, attempt int32, reason string) {
	ctx, cancel := context.WithTimeout(context.Background(), completionTimeout)
	defer cancel()

	err := c.Call(ctx, "FailJob", func(ctx context.Context, cl pb.JobQueueClient) error {
		_, err := cl.FailJob(ctx, &pb.FailJobRequest{Id: id, Reason: reason, Attempt: attempt})
		return err
	})
	if err != nil {
		if alreadyResolved(err) {
			log.Printf("worker: job id=%s attempt=%d was already resolved by the cluster: %v", id, attempt, err)
			return
		}
		log.Printf("worker: FailJob error for id=%s attempt=%d: %v", id, attempt, err)
		return
	}
	log.Printf("worker: coordinator acknowledged failure id=%s attempt=%d", id, attempt)
}

// workDuration returns a random sleep in [lo, hi), or lo when they are equal.
func workDuration(lo, hi time.Duration) time.Duration {
	spread := hi - lo
	if spread <= 0 {
		return lo
	}
	return lo + time.Duration(rand.Int63n(int64(spread)))
}

// isNotFound returns true when the gRPC error carries a NotFound status code.
func isNotFound(err error) bool {
	s, ok := status.FromError(err)
	return ok && s.Code() == codes.NotFound
}

// alreadyResolved reports whether the cluster rejected a report or heartbeat
// because this lease is over: the job has left RUNNING (requeued by the
// watchdog, or finished), or it is running on a newer attempt. It is distinct
// from a leadership redirect, which shares the FailedPrecondition code but
// carries a NotLeader detail.
func alreadyResolved(err error) bool {
	if _, isRedirect := client.NotLeaderDetail(err); isRedirect {
		return false
	}
	s, ok := status.FromError(err)
	if !ok {
		return false
	}
	return s.Code() == codes.FailedPrecondition || s.Code() == codes.NotFound
}
