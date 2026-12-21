package client

import (
	"context"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "job-queue/proto"
)

// lossyLeader is a leader that commits every submit but loses the response to
// the first one for each key, answering Unavailable as a timed-out or dying
// leader would. It deduplicates by key the way FSM.Apply does.
type lossyLeader struct {
	pb.UnimplementedJobQueueServer

	mu       sync.Mutex
	jobs     map[string]string // key -> job id
	created  int
	keysSeen []string
}

func (l *lossyLeader) SubmitJob(_ context.Context, req *pb.SubmitJobRequest) (*pb.SubmitJobResponse, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.keysSeen = append(l.keysSeen, req.IdempotencyKey)

	if id, ok := l.jobs[req.IdempotencyKey]; ok && req.IdempotencyKey != "" {
		return &pb.SubmitJobResponse{Id: id, Deduplicated: true}, nil
	}
	l.created++
	id := fmt.Sprintf("job-%d", l.created)
	l.jobs[req.IdempotencyKey] = id
	return nil, status.Error(codes.Unavailable, "committed, but the response was lost")
}

// Submit's retry after a lost response must carry the same key, so the
// cluster hands back the job the first attempt created instead of a second
// one.
func TestSubmitRetryAfterLostResponseCreatesOneJob(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	leader := &lossyLeader{jobs: map[string]string{}}
	srv := grpc.NewServer()
	pb.RegisterJobQueueServer(srv, leader)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)

	c := newTestClient(t, []string{lis.Addr().String()})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	id, dedup, err := c.Submit(ctx, []byte("p"), 0)
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	if id != "job-1" || !dedup {
		t.Fatalf("Submit = id %q deduplicated %t, want job-1 deduplicated", id, dedup)
	}

	leader.mu.Lock()
	defer leader.mu.Unlock()
	if leader.created != 1 {
		t.Fatalf("leader created %d jobs, want 1", leader.created)
	}
	if len(leader.keysSeen) < 2 {
		t.Fatalf("leader saw %d submits, want a retry", len(leader.keysSeen))
	}
	for i, k := range leader.keysSeen {
		if k == "" || k != leader.keysSeen[0] {
			t.Fatalf("attempt %d carried key %q, want every attempt to carry %q", i+1, k, leader.keysSeen[0])
		}
	}
}

// Two separate Submit calls are two logical jobs and must not share a key.
func TestSubmitUsesAFreshKeyPerCall(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	leader := &lossyLeader{jobs: map[string]string{}}
	srv := grpc.NewServer()
	pb.RegisterJobQueueServer(srv, leader)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)

	c := newTestClient(t, []string{lis.Addr().String()})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	first, _, err := c.Submit(ctx, []byte("p"), 0)
	if err != nil {
		t.Fatalf("first Submit: %v", err)
	}
	second, _, err := c.Submit(ctx, []byte("p"), 0)
	if err != nil {
		t.Fatalf("second Submit: %v", err)
	}
	if first == second {
		t.Fatalf("two Submit calls resolved to the same job %s", first)
	}
}
