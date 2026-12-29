package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"job-queue/internal/effects"
	pb "job-queue/proto"
)

// fakeCoordinator hands out jobs 0..jobs-1 and accepts completions.
type fakeCoordinator struct {
	pb.UnimplementedJobQueueServer
	mu        sync.Mutex
	jobs      int
	next      int
	completed map[string]bool

	attempt       int32 // the attempt every job is handed out on
	failCompletes int   // how many CompleteJob calls get Unavailable first
}

func (f *fakeCoordinator) SendHeartbeat(context.Context, *pb.SendHeartbeatRequest) (*pb.SendHeartbeatResponse, error) {
	return nil, status.Error(codes.NotFound, "no such job")
}

func (f *fakeCoordinator) PollJob(context.Context, *pb.PollJobRequest) (*pb.PollJobResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.next == f.jobs {
		return nil, status.Error(codes.NotFound, "no pending job available")
	}
	f.next++
	return &pb.PollJobResponse{Job: &pb.Job{Id: fmt.Sprintf("job-%d", f.next), Attempt: f.attempt}}, nil
}

func (f *fakeCoordinator) CompleteJob(_ context.Context, req *pb.CompleteJobRequest) (*pb.CompleteJobResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failCompletes > 0 {
		f.failCompletes--
		return nil, status.Error(codes.Unavailable, "try again")
	}
	f.completed[req.Id] = true
	return &pb.CompleteJobResponse{}, nil
}

// startPollers serves f and returns n warmed-up pollers for it.
func startPollers(t *testing.T, f *fakeCoordinator, mode string, n int) ([]*poller, string) {
	t.Helper()
	f.completed = map[string]bool{}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	pb.RegisterJobQueueServer(srv, f)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)

	o := options{mode: mode, coordinators: []string{lis.Addr().String()}, effectsDir: t.TempDir()}
	var pollers []*poller
	for i := range n {
		p, err := newPoller(fmt.Sprintf("poller-%d", i), o)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(p.close)
		if err := p.warmUp(); err != nil {
			t.Fatal(err)
		}
		pollers = append(pollers, p)
	}
	return pollers, o.effectsDir
}

func TestRunPollersFullMode(t *testing.T) {
	f := &fakeCoordinator{jobs: 40, attempt: 1}
	pollers, dir := startPollers(t, f, modeFull, 4)
	samples, start, wall, err := runPollers(pollers)
	if err != nil {
		t.Fatal(err)
	}
	if since := time.Since(start); since < wall || since > time.Minute {
		t.Errorf("the start time is %s ago, with a wall time of %s", since, wall)
	}
	if len(samples) != 40 || len(f.completed) != 40 || wall <= 0 {
		t.Errorf("%d samples, %d completions, wall %s; want 40, 40 and more than 0", len(samples), len(f.completed), wall)
	}
	for _, s := range samples {
		if s.poll <= 0 || s.record <= 0 || s.effect <= 0 || s.complete <= 0 || s.doneAt > wall {
			t.Fatalf("a step was not timed: %+v (wall %s)", s, wall)
		}
	}
	var ids []string
	for id := range f.completed {
		ids = append(ids, id)
	}
	applied, err := effects.ReadApplied(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := checkEffects(ids, applied); err != nil {
		t.Error(err)
	}
	records, err := effects.ReadDir(dir)
	if err != nil || len(records) != 40 {
		t.Errorf("%d execution records, %v; want 40", len(records), err)
	}
}

func TestRunPollersFailsOnRetriedError(t *testing.T) {
	// The client's own retry succeeds, but the run waited for it.
	pollers, _ := startPollers(t, &fakeCoordinator{jobs: 5, attempt: 1, failCompletes: 1}, modeCoordinator, 1)
	_, _, _, err := runPollers(pollers)
	checkErr(t, "one Unavailable", err, "try again")
}

func TestRunPollersFailsOnRequeuedJob(t *testing.T) {
	pollers, _ := startPollers(t, &fakeCoordinator{jobs: 5, attempt: 2}, modeCoordinator, 2)
	_, _, _, err := runPollers(pollers)
	checkErr(t, "attempt 2", err, "requeued")
}

// A lock held past the store's 5 s busy timeout must be reported as
// errStoreTimeout. Any other failure of the store must not be.
func TestStoreTimeoutIsRecognised(t *testing.T) {
	t.Parallel()
	pollers, dir := startPollers(t, &fakeCoordinator{jobs: 5, attempt: 1}, modeFull, 1)
	db, err := sql.Open("sqlite", "file:"+filepath.Join(dir, effects.AppliedFile))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.Exec("BEGIN IMMEDIATE"); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := runPollers(pollers); !errors.Is(err, errStoreTimeout) {
		t.Errorf("with the store locked: got %v, want errStoreTimeout", err)
	}

	pollers, _ = startPollers(t, &fakeCoordinator{jobs: 5, attempt: 1}, modeFull, 1)
	pollers[0].applied.Close()
	if _, _, _, err := runPollers(pollers); err == nil || errors.Is(err, errStoreTimeout) {
		t.Errorf("with the store closed: got %v, want an error that is not errStoreTimeout", err)
	}
}
