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

	// maxAttempts is generous because the alternative to retrying a
	// CompleteJob is orphaning a finished job until the watchdog reclaims it
	// and some worker redoes the work.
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
// transient failures until ctx expires or the attempts are exhausted.
//
// It returns the RPC's error unchanged for outcomes that are real answers —
// NotFound, InvalidArgument, and a FailedPrecondition that is about the job
// rather than about leadership. Those mean the cluster understood the request;
// retrying elsewhere would not change anything.
func (c *Client) Call(ctx context.Context, op string, fn func(context.Context, pb.JobQueueClient) error) error {
	var lastErr error

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			if lastErr != nil {
				return lastErr
			}
			return err
		}

		addr := c.Leader()
		cl, err := c.connect(addr)
		if err != nil {
			lastErr = err
			c.rotate()
			continue
		}

		attemptCtx, cancel := context.WithTimeout(ctx, perAttemptTimeout)
		err = fn(attemptCtx, cl)
		cancel()

		if err == nil {
			return nil
		}
		lastErr = err

		switch detail, isRedirect := NotLeaderDetail(err); {
		case isRedirect && detail.LeaderAddr != "":
			// The cluster told us exactly where to go.
			if detail.LeaderAddr != addr {
				log.Printf("client: %s redirected from %s to leader %s (%s)",
					op, addr, detail.LeaderId, detail.LeaderAddr)
			}
			c.switchTo(detail.LeaderAddr)

		case isRedirect:
			// An election is in progress. This is "come back shortly", not a
			// failure — wait, then try a different node in case one of them
			// has already won.
			//
			// Logged after the wait, unlike the transient case: a concurrent
			// call can move the client meanwhile, so the next address is not
			// known until rotate has run.
			wait := backoff(attempt)
			sleep(ctx, wait)
			logRetry(op, addr, c.rotate(), attempt, wait, "no leader known")

		case isTransient(err):
			// Node down, shutting down, or too slow. Try the next one.
			wait := backoff(attempt)
			logRetry(op, addr, c.rotate(), attempt, wait, fmt.Sprintf("transient error: %v", err))
			sleep(ctx, wait)

		default:
			return err
		}
	}

	return fmt.Errorf("client: %s gave up after %d attempts: %w", op, maxAttempts, lastErr)
}

// logRetry records a retry the caller never sees. Without it, a call that is
// slow because of an election or a dead node leaves no trace in the log. next is
// where the client now points; after the last attempt nothing is sent there.
func logRetry(op, tried, next string, attempt int, wait time.Duration, cause string) {
	log.Printf("client: %s attempt %d/%d at %s: %s; backoff %s, next %s",
		op, attempt, maxAttempts, tried, cause, wait, next)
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
