package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math/rand"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	pb "job-queue/proto"

	"github.com/google/uuid"
)

const (
	coordinatorAddr   = "localhost:50051"
	idleWait          = 2 * time.Second
	minWorkDuration   = 1 * time.Second
	maxWorkDuration   = 3 * time.Second
	failureRate       = 0.10 // 10 % chance a job fails
	heartbeatInterval = 2 * time.Second
)

func main() {
	workerID := uuid.NewString()[:8]
	log.SetPrefix(fmt.Sprintf("[%s] ", workerID))

	conn, err := grpc.NewClient(
		coordinatorAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		log.Fatalf("worker: could not connect to coordinator at %s: %v", coordinatorAddr, err)
	}
	defer conn.Close()

	client := pb.NewJobQueueClient(conn)
	log.Printf("worker: connected to coordinator at %s", coordinatorAddr)

	for {
		job, err := poll(client)
		if err != nil {
			// No work available — back off and retry.
			log.Printf("worker: no job available, waiting %s", idleWait)
			time.Sleep(idleWait)
			continue
		}

		execute(client, job)
	}
}

// poll calls PollJob once and returns the job or an error when none is available.
func poll(client pb.JobQueueClient) (*pb.Job, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := client.PollJob(ctx, &pb.PollJobRequest{})
	if err != nil {
		if isNotFound(err) {
			return nil, errors.New("queue empty")
		}
		log.Printf("worker: PollJob error: %v", err)
		return nil, err
	}

	log.Printf("worker: received job id=%s payload=%q retries=%d",
		resp.Job.Id, resp.Job.Payload, resp.Job.RetryCount)
	return resp.Job, nil
}

// execute simulates running a job, then calls CompleteJob or FailJob.
func execute(client pb.JobQueueClient, job *pb.Job) {
	duration := workDuration()
	log.Printf("worker: executing job id=%s (simulated work for %s)", job.Id, duration.Round(time.Millisecond))

	stopHeartbeat := make(chan struct{})
	go sendHeartbeats(client, job.Id, stopHeartbeat)

	time.Sleep(duration)
	close(stopHeartbeat)

	if rand.Float64() < failureRate {
		reason := "simulated random failure"
		log.Printf("worker: job id=%s FAILED — reason: %s", job.Id, reason)
		failJob(client, job.Id, reason)
		return
	}

	log.Printf("worker: job id=%s completed successfully", job.Id)
	completeJob(client, job.Id)
}

// sendHeartbeats notifies the coordinator that job id is still being worked
// on, once every heartbeatInterval, until stop is closed.
func sendHeartbeats(client pb.JobQueueClient, id string, stop <-chan struct{}) {
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_, err := client.SendHeartbeat(ctx, &pb.SendHeartbeatRequest{Id: id})
			cancel()
			if err != nil {
				log.Printf("worker: SendHeartbeat error for id=%s: %v", id, err)
			}
		}
	}
}

// completeJob calls CompleteJob with retry-on-transient-error.
func completeJob(client pb.JobQueueClient, id string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := client.CompleteJob(ctx, &pb.CompleteJobRequest{Id: id})
	if err != nil {
		log.Printf("worker: CompleteJob error for id=%s: %v", id, err)
		return
	}
	log.Printf("worker: coordinator acknowledged completion id=%s", id)
}

// failJob calls FailJob and logs the coordinator's response.
func failJob(client pb.JobQueueClient, id, reason string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := client.FailJob(ctx, &pb.FailJobRequest{Id: id, Reason: reason})
	if err != nil {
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
