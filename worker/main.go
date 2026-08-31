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
	pb "job-queue/proto"

	"github.com/google/uuid"
)

const (
	idleWait          = 2 * time.Second
	minWorkDuration   = 1 * time.Second
	maxWorkDuration   = 3 * time.Second
	failureRate       = 0.10 // 10 % chance a job fails
	heartbeatInterval = 2 * time.Second

	// completionTimeout bounds how long the worker keeps trying to report an
	// outcome. Generous on purpose: giving up means the job is orphaned until
	// the watchdog reclaims it and someone repeats the work.
	completionTimeout = 30 * time.Second
)

var errQueueEmpty = errors.New("queue empty")

func main() {
	coordinators := flag.String("coordinators", "127.0.0.1:50051,127.0.0.1:50052,127.0.0.1:50053",
		"comma-separated coordinator gRPC addresses; any one is enough to find the leader")
	flag.Parse()

	workerID := uuid.NewString()[:8]
	log.SetPrefix(fmt.Sprintf("[%s] ", workerID))

	addrs := splitAddrs(*coordinators)
	c, err := client.New(addrs)
	if err != nil {
		log.Fatalf("worker: %v", err)
	}
	defer c.Close()
	log.Printf("worker: coordinators %s", strings.Join(addrs, ", "))

	for {
		job, err := poll(c)
		if err != nil {
			// No work available — back off and retry.
			log.Printf("worker: no job available, waiting %s", idleWait)
			time.Sleep(idleWait)
			continue
		}

		execute(c, job)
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

// execute simulates running a job, then reports the outcome.
func execute(c *client.Client, job *pb.Job) {
	duration := workDuration()
	log.Printf("worker: executing job id=%s (simulated work for %s)", job.Id, duration.Round(time.Millisecond))

	stopHeartbeat := make(chan struct{})
	go sendHeartbeats(c, job.Id, stopHeartbeat)

	time.Sleep(duration)
	close(stopHeartbeat)

	if rand.Float64() < failureRate {
		reason := "simulated random failure"
		log.Printf("worker: job id=%s FAILED — reason: %s", job.Id, reason)
		failJob(c, job.Id, reason)
		return
	}

	log.Printf("worker: job id=%s completed successfully", job.Id)
	completeJob(c, job.Id)
}

// sendHeartbeats notifies the leader that job id is still being worked on.
//
// Heartbeats are deliberately best-effort. They are not replicated, so after a
// failover the new leader has none — it grants every running job a fresh
// window, and the next tick of this loop re-establishes liveness.
func sendHeartbeats(c *client.Client, id string, stop <-chan struct{}) {
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			err := c.Call(context.Background(), "SendHeartbeat", func(ctx context.Context, cl pb.JobQueueClient) error {
				_, err := cl.SendHeartbeat(ctx, &pb.SendHeartbeatRequest{Id: id})
				return err
			})
			if err != nil {
				log.Printf("worker: SendHeartbeat error for id=%s: %v", id, err)
			}
		}
	}
}

// completeJob reports success, retrying across leadership changes.
func completeJob(c *client.Client, id string) {
	ctx, cancel := context.WithTimeout(context.Background(), completionTimeout)
	defer cancel()

	err := c.Call(ctx, "CompleteJob", func(ctx context.Context, cl pb.JobQueueClient) error {
		_, err := cl.CompleteJob(ctx, &pb.CompleteJobRequest{Id: id})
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
func failJob(c *client.Client, id, reason string) {
	ctx, cancel := context.WithTimeout(context.Background(), completionTimeout)
	defer cancel()

	err := c.Call(ctx, "FailJob", func(ctx context.Context, cl pb.JobQueueClient) error {
		_, err := cl.FailJob(ctx, &pb.FailJobRequest{Id: id, Reason: reason})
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

// workDuration returns a random sleep between minWorkDuration and maxWorkDuration.
func workDuration() time.Duration {
	spread := maxWorkDuration - minWorkDuration
	return minWorkDuration + time.Duration(rand.Int63n(int64(spread)))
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
