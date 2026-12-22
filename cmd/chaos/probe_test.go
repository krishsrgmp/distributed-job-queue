package main

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "job-queue/proto"
)

// submitServer is a coordinator that only takes submits.
type submitServer struct {
	pb.UnimplementedJobQueueServer
	mu     sync.Mutex
	calls  int
	leader string // if set, every submit is redirected there
	ids    map[string]string
}

func (s *submitServer) SubmitJob(_ context.Context, req *pb.SubmitJobRequest) (*pb.SubmitJobResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.leader != "" {
		st, err := status.New(codes.FailedPrecondition, "not leader").WithDetails(&pb.NotLeader{LeaderAddr: s.leader})
		if err != nil {
			return nil, err
		}
		return nil, st.Err()
	}
	id, ok := s.ids[req.IdempotencyKey]
	if !ok {
		id = "job-" + req.IdempotencyKey
		s.ids[req.IdempotencyKey] = id
	}
	return &pb.SubmitJobResponse{Id: id, Deduplicated: ok}, nil
}

func (s *submitServer) serve(t *testing.T, addr string) string {
	t.Helper()
	l, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	g := grpc.NewServer()
	pb.RegisterJobQueueServer(g, s)
	go g.Serve(l)
	t.Cleanup(g.Stop)
	return l.Addr().String()
}

// One submit is one call to the node named: no redirect followed, no retry.
func TestDirectSubmit(t *testing.T) {
	n1, n2 := &submitServer{ids: map[string]string{}}, &submitServer{ids: map[string]string{}}
	d := newDirect()
	defer d.Close()
	if len(d.addrs) != 3 || d.addrs["node2"] != coordinatorAddrs[1] {
		t.Fatalf("addresses = %v", d.addrs)
	}
	d.addrs = map[string]string{"node1": n1.serve(t, "127.0.0.1:0"), "node2": n2.serve(t, "127.0.0.1:0")}
	n2.leader = d.addrs["node1"]
	ctx := context.Background()

	if err := d.ready(ctx, "node1"); err != nil {
		t.Fatalf("ready: %v", err)
	}
	if a := d.submit(ctx, "node1", "k", []byte("p")); a.err != nil || a.id != "job-k" || a.dedup {
		t.Fatalf("first submit: %s", a)
	}
	if a := d.submit(ctx, "node1", "k", []byte("p")); a.err != nil || a.id != "job-k" || !a.dedup {
		t.Fatalf("second submit: %s", a)
	}
	if a := d.submit(ctx, "node2", "k", []byte("p")); status.Code(a.err) != codes.FailedPrecondition {
		t.Fatalf("submit to a follower: %s, want its refusal", a)
	}
	if n1.calls != 2 || n2.calls != 1 {
		t.Fatalf("%d and %d calls, want 2 and 1", n1.calls, n2.calls)
	}
	if a := d.submit(ctx, "node9", "k", []byte("p")); a.err == nil {
		t.Fatal("submitted to an unknown node")
	}
}

// A node that comes back is reached at once, not when gRPC's own backoff, which
// has grown past a second by then, runs out.
func TestDirectReachesARestartedNode(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close() // nothing listens there now

	d := newDirect()
	defer d.Close()
	d.addrs = map[string]string{"node1": addr}
	ctx := context.Background()
	for end := time.Now().Add(1500 * time.Millisecond); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		if a := d.submit(ctx, "node1", "k", []byte("p")); a.err == nil {
			t.Fatal("a node that is down answered")
		}
	}
	(&submitServer{ids: map[string]string{}}).serve(t, addr)
	ok, _ := waitFor(ctx, 20*time.Millisecond, time.Second, func() bool {
		return d.submit(ctx, "node1", "k", []byte("p")).err == nil
	})
	if !ok {
		t.Fatal("not reached within 1s of coming back")
	}
}
