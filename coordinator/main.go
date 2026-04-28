package main

import (
	"context"
	"errors"
	"log"
	"net"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "job-queue/proto"
	"job-queue/internal/queue"
)

const listenAddr = ":50051"

// server implements the generated pb.JobQueueServer interface.
type server struct {
	pb.UnimplementedJobQueueServer
	q *queue.Queue
}

// PollJob hands the next pending job to a worker.
func (s *server) PollJob(_ context.Context, _ *pb.PollJobRequest) (*pb.PollJobResponse, error) {
	job, err := s.q.Poll()
	if err != nil {
		if errors.Is(err, queue.ErrNoJobAvailable) {
			return nil, status.Error(codes.NotFound, "no pending job available")
		}
		return nil, status.Errorf(codes.Internal, "poll failed: %v", err)
	}

	log.Printf("dispatched job id=%s", job.Id)
	return &pb.PollJobResponse{Job: job}, nil
}

// CompleteJob marks a job as successfully finished.
func (s *server) CompleteJob(_ context.Context, req *pb.CompleteJobRequest) (*pb.CompleteJobResponse, error) {
	if req.Id == "" {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}

	if err := s.q.Complete(req.Id); err != nil {
		return nil, grpcErrFromQueue(err, req.Id)
	}

	log.Printf("completed job id=%s", req.Id)
	return &pb.CompleteJobResponse{}, nil
}

// FailJob marks a job as failed and records the reason.
func (s *server) FailJob(_ context.Context, req *pb.FailJobRequest) (*pb.FailJobResponse, error) {
	if req.Id == "" {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}

	if err := s.q.Fail(req.Id, req.Reason); err != nil {
		return nil, grpcErrFromQueue(err, req.Id)
	}

	log.Printf("failed job id=%s reason=%q", req.Id, req.Reason)
	return &pb.FailJobResponse{}, nil
}

// grpcErrFromQueue maps domain errors to gRPC status codes.
func grpcErrFromQueue(err error, id string) error {
	switch {
	case errors.Is(err, queue.ErrJobNotFound):
		return status.Errorf(codes.NotFound, "job %q not found", id)
	case errors.Is(err, queue.ErrBadTransition):
		return status.Errorf(codes.FailedPrecondition, "job %q is not in RUNNING state", id)
	default:
		return status.Errorf(codes.Internal, "queue error: %v", err)
	}
}

func main() {
	q := queue.New()

	// Seed a couple of demo jobs so workers have something to poll immediately.
	for _, payload := range []string{"task-alpha", "task-beta", "task-gamma"} {
		job, _ := q.Enqueue([]byte(payload))
		log.Printf("enqueued job id=%s payload=%s", job.Id, payload)
	}

	lis, err := net.Listen("tcp", listenAddr)
	if err != nil {
		log.Fatalf("failed to listen on %s: %v", listenAddr, err)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterJobQueueServer(grpcServer, &server{q: q})

	log.Printf("coordinator starting — gRPC listening on %s", listenAddr)
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("coordinator stopped: %v", err)
	}
}
