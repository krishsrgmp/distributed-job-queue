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
	"job-queue/internal/store"
)

const (
	listenAddr = ":50051"
	dbPath     = "jobs.db"
)

// server implements pb.JobQueueServer, combining the in-memory queue with
// SQLite persistence so every state change is durable.
type server struct {
	pb.UnimplementedJobQueueServer
	q *queue.Queue
	s *store.Store
}

// PollJob transitions the next pending job to RUNNING, persists the change,
// and returns the job to the worker.
func (s *server) PollJob(_ context.Context, _ *pb.PollJobRequest) (*pb.PollJobResponse, error) {
	job, err := s.q.Poll()
	if err != nil {
		if errors.Is(err, queue.ErrNoJobAvailable) {
			return nil, status.Error(codes.NotFound, "no pending job available")
		}
		return nil, status.Errorf(codes.Internal, "poll failed: %v", err)
	}

	if err := s.s.UpdateStatus(job); err != nil {
		// Non-fatal: the job is already RUNNING in memory; log and continue.
		log.Printf("coordinator: WARNING — could not persist RUNNING status for id=%s: %v", job.Id, err)
	}

	log.Printf("coordinator: dispatched job id=%s payload=%q", job.Id, job.Payload)
	return &pb.PollJobResponse{Job: job}, nil
}

// CompleteJob marks a job done in both the in-memory queue and the database.
func (s *server) CompleteJob(_ context.Context, req *pb.CompleteJobRequest) (*pb.CompleteJobResponse, error) {
	if req.Id == "" {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}

	if err := s.q.Complete(req.Id); err != nil {
		return nil, grpcErrFromQueue(err, req.Id)
	}

	job := &pb.Job{Id: req.Id, Status: pb.JobStatus_COMPLETED}
	if err := s.s.UpdateStatus(job); err != nil {
		log.Printf("coordinator: WARNING — could not persist COMPLETED status for id=%s: %v", req.Id, err)
	}

	log.Printf("coordinator: completed job id=%s", req.Id)
	return &pb.CompleteJobResponse{}, nil
}

// FailJob marks a job failed in both the in-memory queue and the database.
func (s *server) FailJob(_ context.Context, req *pb.FailJobRequest) (*pb.FailJobResponse, error) {
	if req.Id == "" {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}

	if err := s.q.Fail(req.Id, req.Reason); err != nil {
		return nil, grpcErrFromQueue(err, req.Id)
	}

	// Read the updated job back from the in-memory queue (retry_count already incremented).
	updated, err := s.q.Get(req.Id)
	if err != nil {
		log.Printf("coordinator: WARNING — could not read updated job id=%s: %v", req.Id, err)
		updated = &pb.Job{Id: req.Id, Status: pb.JobStatus_FAILED}
	}
	if err := s.s.UpdateStatus(updated); err != nil {
		log.Printf("coordinator: WARNING — could not persist FAILED status for id=%s: %v", req.Id, err)
	}

	log.Printf("coordinator: failed job id=%s reason=%q", req.Id, req.Reason)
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
	// ── Store ─────────────────────────────────────────────────────────────────
	st, err := store.Open(dbPath)
	if err != nil {
		log.Fatalf("coordinator: open store: %v", err)
	}
	defer st.Close()
	log.Printf("coordinator: opened database %q", dbPath)

	// ── In-memory queue ───────────────────────────────────────────────────────
	q := queue.New()

	// Replay any unfinished jobs (PENDING / RUNNING) from the previous run.
	// Jobs that were RUNNING when the coordinator last crashed are reset to
	// PENDING so they will be re-dispatched.
	unfinished, err := st.GetUnfinished()
	if err != nil {
		log.Fatalf("coordinator: load unfinished jobs: %v", err)
	}
	for _, job := range unfinished {
		if job.Status == pb.JobStatus_RUNNING {
			log.Printf("coordinator: resetting crashed job id=%s to PENDING", job.Id)
			job.Status = pb.JobStatus_PENDING
			if err := st.UpdateStatus(job); err != nil {
				log.Printf("coordinator: WARNING — could not reset id=%s: %v", job.Id, err)
			}
		}
		if err := q.EnqueueExisting(job); err != nil {
			log.Printf("coordinator: WARNING — could not replay id=%s: %v", job.Id, err)
		}
	}
	if len(unfinished) > 0 {
		log.Printf("coordinator: replayed %d unfinished job(s) from database", len(unfinished))
	} else {
		log.Printf("coordinator: no unfinished jobs in database — seeding demo jobs")
		for _, payload := range []string{"task-alpha", "task-beta", "task-gamma"} {
			job, err := q.Enqueue([]byte(payload))
			if err != nil {
				log.Fatalf("coordinator: enqueue: %v", err)
			}
			if err := st.Save(job); err != nil {
				log.Fatalf("coordinator: save job: %v", err)
			}
			log.Printf("coordinator: enqueued job id=%s payload=%s", job.Id, payload)
		}
	}

	// ── gRPC server ───────────────────────────────────────────────────────────
	lis, err := net.Listen("tcp", listenAddr)
	if err != nil {
		log.Fatalf("coordinator: listen on %s: %v", listenAddr, err)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterJobQueueServer(grpcServer, &server{q: q, s: st})

	log.Printf("coordinator: gRPC server listening on %s", listenAddr)
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("coordinator: server stopped: %v", err)
	}
}
