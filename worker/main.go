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
	effects     *effects.Writer
}

func main() {
	coordinators := flag.String("coordinators", "127.0.0.1:50051,127.0.0.1:50052,127.0.0.1:50053",
		"comma-separated coordinator gRPC addresses; any one is enough to find the leader")
	failureRate := flag.Float64("failure-rate", 0.10, "probability in [0,1] that a simulated job fails")
	workMin := flag.Duration("work-min", 1*time.Second, "shortest simulated job duration")
	workMax := flag.Duration("work-max", 3*time.Second, "longest simulated job duration")
	effectsDir := flag.String("effects-dir", "data/effects",
		"directory for this worker's side-effect records (<worker-id>.jsonl)")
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

	cfg := config{
		workerID:    workerID,
		failureRate: *failureRate,
		workMin:     *workMin,
		workMax:     *workMax,
		effects:     ew,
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

	log.Printf("worker: received job id=%s payload=%q retries=%d", job.Id, job.Payload, job.RetryCount)
	return job, nil
}

// execute simulates running a job, records the side effect, then reports the
// outcome.
func execute(c *client.Client, cfg config, job *pb.Job) {
	duration := workDuration(cfg.workMin, cfg.workMax)
	log.Printf("worker: executing job id=%s (simulated work for %s)", job.Id, duration.Round(time.Millisecond))

	stopHeartbeat := make(chan struct{})
	go sendHeartbeats(c, job.Id, job.Attempt, stopHeartbeat)

	time.Sleep(duration)
	close(stopHeartbeat)

	failed := rand.Float64() < cfg.failureRate
	outcome := effects.OutcomeSuccess
	if failed {
		outcome = effects.OutcomeFailure
	}

	// The side effect happens here: after the work, before the coordinator
	// hears about it. Nothing checks whether this job's work was already done
	// by someone else — that is the gap the chaos harness exposes.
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

	log.Printf("worker: job id=%s completed successfully", job.Id)
	completeJob(c, job.Id, job.Attempt)
}

// sendHeartbeats notifies the leader that job id is still being worked on.
//
// Heartbeats are deliberately best-effort. They are not replicated, so after a
// failover the new leader has none — it grants every running job a fresh
// window, and the next tick of this loop re-establishes liveness.
func sendHeartbeats(c *client.Client, id string, attempt int32, stop <-chan struct{}) {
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
			if err != nil {
				log.Printf("worker: SendHeartbeat error for id=%s: %v", id, err)
			}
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
			// A retry landed after the first attempt had in fact succeeded, or
			// the watchdog reclaimed the job while we were working. Either way
			// the job is no longer ours and there is nothing to report.
			log.Printf("worker: job id=%s was already resolved by the cluster: %v", id, err)
			return
		}
		log.Printf("worker: CompleteJob error for id=%s: %v", id, err)
		return
	}
	log.Printf("worker: coordinator acknowledged completion id=%s", id)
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
			log.Printf("worker: job id=%s was already resolved by the cluster: %v", id, err)
			return
		}
		log.Printf("worker: FailJob error for id=%s: %v", id, err)
		return
	}
	log.Printf("worker: coordinator acknowledged failure id=%s", id)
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

// alreadyResolved reports whether the cluster rejected an outcome because the
// job has already left RUNNING — completed by an earlier attempt of ours, or
// requeued by the watchdog. It is distinct from a leadership redirect, which
// shares the FailedPrecondition code but carries a NotLeader detail.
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
