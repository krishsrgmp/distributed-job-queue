package client

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "job-queue/proto"
)

// fakeCoordinator is a real gRPC server that behaves like one node of the
// cluster. Its role can be changed mid-test to simulate a failover.
type fakeCoordinator struct {
	pb.UnimplementedJobQueueServer

	addr string
	id   string

	mu         sync.Mutex
	leader     bool
	leaderAddr string // what to redirect to; empty means "election in progress"
	leaderID   string

	polls atomic.Int32
}

func (f *fakeCoordinator) setRole(leader bool, leaderID, leaderAddr string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.leader, f.leaderID, f.leaderAddr = leader, leaderID, leaderAddr
}

// notLeader mirrors what the coordinator's interceptor returns.
func (f *fakeCoordinator) notLeader() error {
	f.mu.Lock()
	id, addr := f.leaderID, f.leaderAddr
	f.mu.Unlock()

	st := status.New(codes.FailedPrecondition, "not leader")
	detailed, err := st.WithDetails(&pb.NotLeader{LeaderId: id, LeaderAddr: addr})
	if err != nil {
		return st.Err()
	}
	return detailed.Err()
}

func (f *fakeCoordinator) isLeader() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.leader
}

func (f *fakeCoordinator) PollJob(context.Context, *pb.PollJobRequest) (*pb.PollJobResponse, error) {
	if !f.isLeader() {
		return nil, f.notLeader()
	}
	f.polls.Add(1)
	return &pb.PollJobResponse{Job: &pb.Job{Id: "job-from-" + f.id, Status: pb.JobStatus_RUNNING}}, nil
}

func (f *fakeCoordinator) CompleteJob(context.Context, *pb.CompleteJobRequest) (*pb.CompleteJobResponse, error) {
	if !f.isLeader() {
		return nil, f.notLeader()
	}
	return &pb.CompleteJobResponse{}, nil
}

// FailJob always reports a job-level FailedPrecondition, which shares a status
// code with the redirect but must NOT be retried.
func (f *fakeCoordinator) FailJob(context.Context, *pb.FailJobRequest) (*pb.FailJobResponse, error) {
	if !f.isLeader() {
		return nil, f.notLeader()
	}
	return nil, status.Error(codes.FailedPrecondition, `job "x" is not in RUNNING state`)
}

// startFakes brings up n coordinators on loopback and returns them plus their
// addresses, in order.
func startFakes(t *testing.T, n int) ([]*fakeCoordinator, []string) {
	t.Helper()

	var (
		nodes []*fakeCoordinator
		addrs []string
	)
	for i := 0; i < n; i++ {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		node := &fakeCoordinator{addr: lis.Addr().String(), id: fmt.Sprintf("node%d", i+1)}
		srv := grpc.NewServer()
		pb.RegisterJobQueueServer(srv, node)
		go srv.Serve(lis)
		t.Cleanup(srv.Stop)

		nodes = append(nodes, node)
		addrs = append(addrs, node.addr)
	}
	return nodes, addrs
}

func newTestClient(t *testing.T, addrs []string) *Client {
	t.Helper()
	c, err := New(addrs)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func pollOnce(c *Client) (*pb.Job, error) {
	var job *pb.Job
	err := c.Call(context.Background(), "PollJob", func(ctx context.Context, cl pb.JobQueueClient) error {
		resp, err := cl.PollJob(ctx, &pb.PollJobRequest{})
		if err != nil {
			return err
		}
		job = resp.Job
		return nil
	})
	return job, err
}

// The core behaviour: a worker that starts out talking to a follower ends up on
// the leader without the caller knowing anything happened.
func TestCallFollowsRedirectToLeader(t *testing.T) {
	nodes, addrs := startFakes(t, 3)
	nodes[0].setRole(false, "node3", addrs[2])
	nodes[1].setRole(false, "node3", addrs[2])
	nodes[2].setRole(true, "node3", addrs[2])

	c := newTestClient(t, addrs) // starts on addrs[0], a follower

	job, err := pollOnce(c)
	if err != nil {
		t.Fatalf("Call: %v", err)
	}
	if job.Id != "job-from-node3" {
		t.Fatalf("job came from %q, want the leader node3", job.Id)
	}
	if c.Leader() != addrs[2] {
		t.Fatalf("client is pointed at %s, want the leader %s", c.Leader(), addrs[2])
	}

	// Subsequent calls must go straight to the leader, not re-discover it.
	before := nodes[2].polls.Load()
	if _, err := pollOnce(c); err != nil {
		t.Fatalf("second Call: %v", err)
	}
	if got := nodes[2].polls.Load(); got != before+1 {
		t.Fatalf("leader saw %d polls, want %d — the client did not remember the leader", got, before+1)
	}
}

// An empty leader_addr means an election is in progress. That is a "retry
// shortly", not a failure — the call must survive it.
func TestCallWaitsOutAnElection(t *testing.T) {
	nodes, addrs := startFakes(t, 3)
	for _, n := range nodes {
		n.setRole(false, "", "") // nobody knows who leads
	}

	c := newTestClient(t, addrs)

	// Elect node2 shortly after the call starts.
	go func() {
		time.Sleep(400 * time.Millisecond)
		nodes[1].setRole(true, "node2", addrs[1])
		nodes[0].setRole(false, "node2", addrs[1])
		nodes[2].setRole(false, "node2", addrs[1])
	}()

	job, err := pollOnce(c)
	if err != nil {
		t.Fatalf("Call did not survive an election: %v", err)
	}
	if job.Id != "job-from-node2" {
		t.Fatalf("job came from %q, want node2", job.Id)
	}
}

// A node that is simply down must not stall the caller: rotate past it.
func TestCallRoutesAroundADeadNode(t *testing.T) {
	nodes, addrs := startFakes(t, 3)
	nodes[1].setRole(true, "node2", addrs[1])

	// Point the client at a dead address first.
	dead := mustFreeAddr(t)
	c := newTestClient(t, append([]string{dead}, addrs...))

	job, err := pollOnce(c)
	if err != nil {
		t.Fatalf("Call: %v", err)
	}
	if job.Id != "job-from-node2" {
		t.Fatalf("job came from %q, want node2", job.Id)
	}
}

// A FailedPrecondition without a NotLeader detail is a real answer about the
// job. Retrying it against other nodes would be wrong and would hide the cause.
func TestCallDoesNotRetryJobLevelFailedPrecondition(t *testing.T) {
	nodes, addrs := startFakes(t, 3)
	for i, n := range nodes {
		n.setRole(i == 0, "node1", addrs[0])
	}

	c := newTestClient(t, addrs)

	start := time.Now()
	err := c.Call(context.Background(), "FailJob", func(ctx context.Context, cl pb.JobQueueClient) error {
		_, err := cl.FailJob(ctx, &pb.FailJobRequest{Id: "x", Reason: "r"})
		return err
	})
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("expected the job-level error to surface")
	}
	if _, isRedirect := NotLeaderDetail(err); isRedirect {
		t.Fatal("job-level error was misread as a leadership redirect")
	}
	st, _ := status.FromError(err)
	if st.Code() != codes.FailedPrecondition {
		t.Fatalf("error code = %v, want FailedPrecondition passed through unchanged", st.Code())
	}
	// If it had been retried, backoff would have made this take much longer.
	if elapsed > time.Second {
		t.Fatalf("took %v — the error was retried instead of returned", elapsed)
	}
}

// NotLeaderDetail is what separates a redirect from an ordinary
// FailedPrecondition; both share a status code.
func TestNotLeaderDetailDistinguishesRedirects(t *testing.T) {
	plain := status.Error(codes.FailedPrecondition, "job is not in RUNNING state")
	if _, ok := NotLeaderDetail(plain); ok {
		t.Fatal("a plain FailedPrecondition was read as a redirect")
	}

	st, err := status.New(codes.FailedPrecondition, "not leader").
		WithDetails(&pb.NotLeader{LeaderId: "node2", LeaderAddr: "127.0.0.1:50052"})
	if err != nil {
		t.Fatalf("WithDetails: %v", err)
	}
	detail, ok := NotLeaderDetail(st.Err())
	if !ok {
		t.Fatal("a redirect was not recognised")
	}
	if detail.LeaderAddr != "127.0.0.1:50052" || detail.LeaderId != "node2" {
		t.Fatalf("detail = %+v, want node2 at 127.0.0.1:50052", detail)
	}

	if _, ok := NotLeaderDetail(status.Error(codes.NotFound, "nope")); ok {
		t.Fatal("a NotFound was read as a redirect")
	}
	if _, ok := NotLeaderDetail(nil); ok {
		t.Fatal("nil was read as a redirect")
	}
}

// Redirects survive a leadership change mid-flight: the client re-follows
// rather than sticking to the node that used to lead.
func TestCallRefollowsAfterFailover(t *testing.T) {
	nodes, addrs := startFakes(t, 3)
	nodes[0].setRole(true, "node1", addrs[0])
	nodes[1].setRole(false, "node1", addrs[0])
	nodes[2].setRole(false, "node1", addrs[0])

	c := newTestClient(t, addrs)
	if _, err := pollOnce(c); err != nil {
		t.Fatalf("initial Call: %v", err)
	}
	if c.Leader() != addrs[0] {
		t.Fatalf("client on %s, want node1", c.Leader())
	}

	// node3 takes over.
	nodes[0].setRole(false, "node3", addrs[2])
	nodes[1].setRole(false, "node3", addrs[2])
	nodes[2].setRole(true, "node3", addrs[2])

	job, err := pollOnce(c)
	if err != nil {
		t.Fatalf("Call after failover: %v", err)
	}
	if job.Id != "job-from-node3" {
		t.Fatalf("job came from %q, want the new leader node3", job.Id)
	}
	if c.Leader() != addrs[2] {
		t.Fatalf("client stayed on %s after failover, want %s", c.Leader(), addrs[2])
	}
}

func TestCallRespectsCallerDeadline(t *testing.T) {
	nodes, addrs := startFakes(t, 3)
	for _, n := range nodes {
		n.setRole(false, "", "") // permanent election, nobody ever wins
	}
	c := newTestClient(t, addrs)

	ctx, cancel := context.WithTimeout(context.Background(), 600*time.Millisecond)
	defer cancel()

	start := time.Now()
	err := c.Call(ctx, "PollJob", func(ctx context.Context, cl pb.JobQueueClient) error {
		_, err := cl.PollJob(ctx, &pb.PollJobRequest{})
		return err
	})
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("Call succeeded despite no leader ever being elected")
	}
	// Without the deadline, maxAttempts of backoff would run for many seconds.
	if elapsed > 3*time.Second {
		t.Fatalf("Call ran for %v, ignoring the caller's %v deadline", elapsed, 600*time.Millisecond)
	}
}

// captureLog runs fn and returns the lines it logged.
func captureLog(t *testing.T, fn func()) []string {
	t.Helper()
	var buf bytes.Buffer
	out, flags := log.Writer(), log.Flags()
	log.SetOutput(&buf)
	log.SetFlags(0)
	defer func() {
		log.SetOutput(out)
		log.SetFlags(flags)
	}()
	fn()
	text := strings.TrimSpace(buf.String())
	if text == "" {
		return nil
	}
	return strings.Split(text, "\n")
}

// Waiting out an election leaves one line per retry, naming the operation, the
// address tried, the backoff and the address next.
func TestCallLogsRetryWhenNoLeaderIsKnown(t *testing.T) {
	nodes, addrs := startFakes(t, 3)
	nodes[0].setRole(false, "", "")
	nodes[1].setRole(false, "", "")
	nodes[2].setRole(true, "node3", addrs[2])
	c := newTestClient(t, addrs)

	lines := captureLog(t, func() {
		if _, err := pollOnce(c); err != nil {
			t.Errorf("Call: %v", err)
		}
	})
	want := []string{
		fmt.Sprintf("client: PollJob attempt 1/12 at %s: no leader known; backoff 250ms, next %s", addrs[0], addrs[1]),
		fmt.Sprintf("client: PollJob attempt 2/12 at %s: no leader known; backoff 500ms, next %s", addrs[1], addrs[2]),
	}
	if len(lines) != len(want) || lines[0] != want[0] || lines[1] != want[1] {
		t.Fatalf("logged:\n%s\nwant:\n%s", strings.Join(lines, "\n"), strings.Join(want, "\n"))
	}
}

// Same for a node that is down, whose line also carries the error.
func TestCallLogsRetryOnTransientError(t *testing.T) {
	nodes, addrs := startFakes(t, 1)
	nodes[0].setRole(true, "node1", addrs[0])
	dead := mustFreeAddr(t)
	c := newTestClient(t, []string{dead, addrs[0]})

	lines := captureLog(t, func() {
		if _, err := pollOnce(c); err != nil {
			t.Errorf("Call: %v", err)
		}
	})
	if len(lines) != 1 {
		t.Fatalf("logged %d lines, want 1:\n%s", len(lines), strings.Join(lines, "\n"))
	}
	prefix := fmt.Sprintf("client: PollJob attempt 1/12 at %s: transient error: ", dead)
	suffix := fmt.Sprintf("; backoff 250ms, next %s", addrs[0])
	if !strings.HasPrefix(lines[0], prefix) || !strings.HasSuffix(lines[0], suffix) ||
		!strings.Contains(lines[0], "code = Unavailable") {
		t.Fatalf("logged %q, want %q...%q with the Unavailable error between", lines[0], prefix, suffix)
	}
}

// A real answer is not a retry, so it adds no line.
func TestCallLogsNoRetryForARealAnswer(t *testing.T) {
	nodes, addrs := startFakes(t, 1)
	nodes[0].setRole(true, "node1", addrs[0])
	c := newTestClient(t, addrs)

	lines := captureLog(t, func() {
		if _, err := pollOnce(c); err != nil {
			t.Errorf("Call: %v", err)
		}
		err := c.Call(context.Background(), "FailJob", func(ctx context.Context, cl pb.JobQueueClient) error {
			_, err := cl.FailJob(ctx, &pb.FailJobRequest{Id: "x"})
			return err
		})
		if status.Code(err) != codes.FailedPrecondition {
			t.Errorf("FailJob = %v, want FailedPrecondition", err)
		}
	})
	if len(lines) != 0 {
		t.Fatalf("logged %d line(s), want none:\n%s", len(lines), strings.Join(lines, "\n"))
	}
}

func TestNewRejectsEmptyAddressList(t *testing.T) {
	if _, err := New(nil); err == nil {
		t.Fatal("New(nil) succeeded, want an error")
	}
}

// mustFreeAddr returns an address with nothing listening on it.
func mustFreeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := l.Addr().String()
	l.Close()
	return addr
}
