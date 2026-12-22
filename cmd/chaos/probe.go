package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"

	pb "job-queue/proto"
)

const (
	// directTimeout bounds one direct submit. It matches the coordinator's own
	// limit on a proposal, so a late acknowledgment is seen, not missed.
	directTimeout = 5 * time.Second
	// redialEvery caps gRPC's reconnect backoff. Its default starts at 1 s and
	// grows, which would hide a node that is back behind a stale connection.
	redialEvery = 50 * time.Millisecond
)

// answer is what one submit came back with.
type answer struct {
	id    string
	dedup bool
	err   error
}

// submitter sends one submit to one named node.
type submitter interface {
	// ready connects to node, so that the next submit loses no time to dialing.
	ready(ctx context.Context, node string) error
	submit(ctx context.Context, node, key string, payload []byte) answer
}

// direct submits to the node it is told to, once. internal/client would follow
// redirects and retry, and then an acknowledgment could come from another node,
// and deduplicated=true from the client's own earlier try.
//
// It may be used from several goroutines at once.
type direct struct {
	addrs map[string]string // node -> gRPC address
	mu    sync.Mutex        // guards conns
	conns map[string]*grpc.ClientConn
}

func newDirect() *direct {
	d := &direct{addrs: map[string]string{}, conns: map[string]*grpc.ClientConn{}}
	for i, node := range nodeIDs {
		d.addrs[node] = coordinatorAddrs[i]
	}
	return d
}

func (d *direct) conn(node string) (*grpc.ClientConn, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if c := d.conns[node]; c != nil {
		return c, nil
	}
	addr, ok := d.addrs[node]
	if !ok {
		return nil, fmt.Errorf("no address for node %q", node)
	}
	c, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: redialEvery, Multiplier: 1, MaxDelay: redialEvery},
			MinConnectTimeout: time.Second,
		}))
	if err != nil {
		return nil, err
	}
	d.conns[node] = c
	return c, nil
}

func (d *direct) ready(ctx context.Context, node string) error {
	c, err := d.conn(node)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, directTimeout)
	defer cancel()
	for {
		s := c.GetState()
		if s == connectivity.Ready {
			return nil
		}
		c.Connect()
		if !c.WaitForStateChange(ctx, s) {
			return fmt.Errorf("connect to %s: still %s: %w", node, s, ctx.Err())
		}
	}
}

func (d *direct) submit(ctx context.Context, node, key string, payload []byte) answer {
	c, err := d.conn(node)
	if err != nil {
		return answer{err: err}
	}
	ctx, cancel := context.WithTimeout(ctx, directTimeout)
	defer cancel()
	resp, err := pb.NewJobQueueClient(c).SubmitJob(ctx, &pb.SubmitJobRequest{Payload: payload, IdempotencyKey: key})
	if err != nil {
		return answer{err: err}
	}
	return answer{id: resp.Id, dedup: resp.Deduplicated}
}

func (d *direct) Close() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	var errs []error
	for _, c := range d.conns {
		errs = append(errs, c.Close())
	}
	return errors.Join(errs...)
}
