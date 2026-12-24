// Package client dials a coordinator cluster and keeps talking to whichever
// node is currently the leader.
//
// Only the leader accepts worker RPCs; every other node answers with a
// FailedPrecondition carrying a NotLeader detail (see proto/queue.proto). This
// package turns that redirect into something callers never have to think about:
// Call retries against the address the cluster names, and backs off when an
// election is still in progress.
package client

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	pb "job-queue/proto"
)

const (
	// perAttemptTimeout bounds a single RPC. The overall deadline belongs to
	// the context the caller passes to Call.
	perAttemptTimeout = 5 * time.Second

	// maxAttempts bounds a call whose context has no deadline, which would
	// otherwise retry forever. A call with a deadline has no such limit: tries
	// can run out long before the time does, since redirects use them up too.
	maxAttempts = 12

	minBackoff = 250 * time.Millisecond
	maxBackoff = 2 * time.Second
)

// Client is a leader-following handle to the coordinator cluster.
//
// Connections are lazy (grpc.NewClient does not dial until first use) and kept
// open per address, so following a redirect costs nothing after the first time.
type Client struct {
	mu      sync.Mutex
	addrs   []string
	current string
	conns   map[string]*grpc.ClientConn
	clients map[string]pb.JobQueueClient

	backoff func(attempt int) time.Duration // replaced in tests
}

// New returns a Client over the given coordinator gRPC addresses. Any one of
// them is enough to find the leader; the rest matter when that one is down.
func New(addrs []string) (*Client, error) {
	if len(addrs) == 0 {
		return nil, errors.New("client: no coordinator addresses given")
	}

	c := &Client{
		addrs:   append([]string(nil), addrs...),
		current: addrs[0],
		conns:   make(map[string]*grpc.ClientConn, len(addrs)),
		clients: make(map[string]pb.JobQueueClient, len(addrs)),
		backoff: backoff,
	}
	for _, addr := range addrs {
		if _, err := c.connect(addr); err != nil {
			c.Close()
			return nil, err
		}
	}
	return c, nil
}

// connect returns the client for addr, dialing it if this is the first time.
// Callers must hold no lock; connect takes it itself only when mutating.
func (c *Client) connect(addr string) (pb.JobQueueClient, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.connectLocked(addr)
}

func (c *Client) connectLocked(addr string) (pb.JobQueueClient, error) {
	if cl, ok := c.clients[addr]; ok {
		return cl, nil
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("client: connect to %s: %w", addr, err)
	}
	c.conns[addr] = conn
	c.clients[addr] = pb.NewJobQueueClient(conn)
	return c.clients[addr], nil
}

// Leader returns the address Call will try next. It is a belief, not a fact —
// the cluster may have moved on.
func (c *Client) Leader() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.current
}

// switchTo points subsequent calls at addr, dialing it if it is new. A redirect
// to an address outside the configured list is unusual but harmless to honour.
func (c *Client) switchTo(addr string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, err := c.connectLocked(addr); err != nil {
		log.Printf("client: WARNING — cannot reach redirect target %s: %v", addr, err)
		return
	}
	c.current = addr
}

// rotate moves to the next configured address and returns it. Used when the
// current node is unreachable, or when nobody knows who the leader is and
// guessing is the only way forward.
func (c *Client) rotate() string {
	c.mu.Lock()
	defer c.mu.Unlock()

	for i, addr := range c.addrs {
		if addr == c.current {
			c.current = c.addrs[(i+1)%len(c.addrs)]
			return c.current
		}
	}
	c.current = c.addrs[0]
	return c.current
}

// Call runs fn against the current leader, following redirects and retrying
// transient failures until ctx expires. If ctx has no deadline, it stops after
// maxAttempts tries instead.
//
// It returns the RPC's error unchanged for outcomes that are real answers —
// NotFound, InvalidArgument, and a FailedPrecondition that is about the job
// rather than about leadership. Those mean the cluster understood the request;
// retrying elsewhere would not change anything. If it gives up, the error says
// how many tries it made and for how long, and wraps the last one's error.
//
// A redirect is followed at once, but no address is tried twice without a wait
// in between. So nodes that redirect to each other, or to themselves, cannot
// make Call spin.
func (c *Client) Call(ctx context.Context, op string, fn func(context.Context, pb.JobQueueClient) error) error {
	limit := maxAttempts
	if _, ok := ctx.Deadline(); ok {
		limit = 0
	}
	start := time.Now()
	attempt := 0
	var lastErr error

	addr := c.Leader()
	tried := map[string]bool{} // addresses tried since the last wait

	for ctx.Err() == nil && (limit == 0 || attempt < limit) {
		attempt++
		tried[addr] = true
		err := c.try(ctx, addr, fn)
		if err == nil {
			return nil
		}
		lastErr = err

		detail, isRedirect := NotLeaderDetail(err)
		if !isRedirect && !isTransient(err) {
			return err
		}
		if ctx.Err() != nil {
			break // no time for another try, so don't log one
		}

		if isRedirect && detail.LeaderAddr != "" && !tried[detail.LeaderAddr] {
			// The cluster told us exactly where to go. Go there even if a
			// concurrent call moves the client meanwhile: that could be to an
			// address this call has just tried.
			log.Printf("client: %s redirected from %s to leader %s (%s)",
				op, addr, detail.LeaderId, detail.LeaderAddr)
			c.switchTo(detail.LeaderAddr)
			addr = detail.LeaderAddr
			continue
		}

		wait := c.backoff(attempt)
		if isRedirect {
			// Either an election is in progress, or the node is out of date: it
			// names itself, or a node that has just sent us elsewhere. This is
			// "come back shortly", not a failure — wait, then try a different
			// node in case one of them has already won.
			//
			// Logged after the wait, unlike the transient case: a concurrent
			// call can move the client meanwhile, so the next address is not
			// known until rotate has run.
			cause := "no leader known"
			switch detail.LeaderAddr {
			case "":
			case addr:
				cause = "it names itself as leader"
			default:
				cause = fmt.Sprintf("redirected to %s (%s), which was just tried", detail.LeaderId, detail.LeaderAddr)
			}
			sleep(ctx, wait)
			from := addr
			addr = c.rotate()
			logRetry(op, from, addr, attempt, limit, wait, cause)
		} else {
			// Node down, shutting down, or too slow. Try the next one.
			logRetry(op, addr, c.rotate(), attempt, limit, wait, fmt.Sprintf("transient error: %v", err))
			sleep(ctx, wait)
			addr = c.Leader()
		}
		clear(tried)
	}

	if lastErr == nil {
		lastErr = ctx.Err() // expired before the first try
	}
	return fmt.Errorf("client: %s gave up after %d attempts in %s: %w",
		op, attempt, time.Since(start).Round(time.Millisecond), lastErr)
}

// try runs fn once, against addr. An address that cannot even be dialed counts
// as unavailable, like a node that is down.
func (c *Client) try(ctx context.Context, addr string, fn func(context.Context, pb.JobQueueClient) error) error {
	cl, err := c.connect(addr)
	if err != nil {
		return status.Error(codes.Unavailable, err.Error())
	}
	ctx, cancel := context.WithTimeout(ctx, perAttemptTimeout)
	defer cancel()
	return fn(ctx, cl)
}

// logRetry records a retry the caller never sees. Without it, a call that is
// slow because of an election or a dead node leaves no trace in the log. next is
// where the client now points; after the last attempt nothing is sent there.
// limit is 0 for a call bounded by its deadline.
func logRetry(op, tried, next string, attempt, limit int, wait time.Duration, cause string) {
	n := fmt.Sprint(attempt)
	if limit > 0 {
		n = fmt.Sprintf("%d/%d", attempt, limit)
	}
	log.Printf("client: %s attempt %s at %s: %s; backoff %s, next %s",
		op, n, tried, cause, wait, next)
}

// NotLeaderDetail extracts the redirect from a gRPC error, if it carries one.
//
// The detail is what distinguishes a leadership redirect from an ordinary
// FailedPrecondition such as "job is not in RUNNING state" — both share the
// same status code.
func NotLeaderDetail(err error) (*pb.NotLeader, bool) {
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.FailedPrecondition {
		return nil, false
	}
	for _, d := range st.Details() {
		if nl, ok := d.(*pb.NotLeader); ok {
			return nl, true
		}
	}
	return nil, false
}

// isTransient reports whether retrying against another node could help.
func isTransient(err error) bool {
	st, ok := status.FromError(err)
	if !ok {
		return false
	}
	switch st.Code() {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Aborted:
		return true
	default:
		return false
	}
}

func backoff(attempt int) time.Duration {
	d := minBackoff * time.Duration(attempt)
	if d > maxBackoff {
		return maxBackoff
	}
	return d
}

// sleep waits for d, or returns early if ctx is done.
func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

// Close releases every connection.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	var firstErr error
	for _, conn := range c.conns {
		if err := conn.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	c.conns = map[string]*grpc.ClientConn{}
	c.clients = map[string]pb.JobQueueClient{}
	return firstErr
}
