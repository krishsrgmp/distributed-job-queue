package client

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "job-queue/proto"
)

// trace records what one Call did, in order: each address tried, and "wait"
// for each backoff.
type trace struct {
	c      *Client
	events []string
}

const waited = "wait"

// newTrace returns a client that backs off for wait each time, and its trace.
func newTrace(t *testing.T, addrs []string, wait time.Duration) *trace {
	tr := &trace{c: newTestClient(t, addrs)}
	tr.c.backoff = func(int) time.Duration {
		tr.events = append(tr.events, waited)
		return wait
	}
	return tr
}

func (tr *trace) tries() int {
	n := 0
	for _, e := range tr.events {
		if e != waited {
			n++
		}
	}
	return n
}

// call makes one PollJob call. before, if set, runs before the nth try.
func (tr *trace) call(ctx context.Context, before func(n int)) error {
	return tr.c.Call(ctx, "PollJob", func(ctx context.Context, cl pb.JobQueueClient) error {
		for addr, known := range tr.c.clients {
			if known == cl {
				tr.events = append(tr.events, addr)
			}
		}
		if before != nil {
			before(tr.tries())
		}
		_, err := cl.PollJob(ctx, &pb.PollJobRequest{})
		return err
	})
}

// checkNoSpin fails if any address was tried twice with no wait in between.
func (tr *trace) checkNoSpin(t *testing.T) {
	t.Helper()
	seen := map[string]bool{}
	for i, e := range tr.events {
		if e == waited {
			clear(seen)
			continue
		}
		if seen[e] {
			t.Fatalf("event %d tried %s again without a wait: %v", i, e, tr.events[:i+1])
		}
		seen[e] = true
	}
}

func deadline(t *testing.T, d time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

// The leader-kills case: leaders die in turn, and the surviving node keeps
// naming a dead one. Every round costs two tries, so 12 of them ran out long
// before the caller's deadline. With a deadline, the call must go on until a
// leader answers.
func TestCallWithDeadlineOutlastsRedirectsToDeadLeaders(t *testing.T) {
	nodes, addrs := startFakes(t, 1)
	dead1, dead2 := mustFreeAddr(t), mustFreeAddr(t)
	nodes[0].setRole(false, "node2", dead1)
	tr := newTrace(t, []string{addrs[0], dead1, dead2}, time.Millisecond)

	err := tr.call(deadline(t, 20*time.Second), func(n int) {
		switch n {
		case 15:
			nodes[0].setRole(false, "node3", dead2)
		case 40:
			nodes[0].setRole(true, "node1", addrs[0])
		}
	})
	if err != nil {
		t.Fatalf("Call gave up after %d tries: %v", tr.tries(), err)
	}
	if tr.tries() < 40 {
		t.Fatalf("Call succeeded after %d tries, before there was a leader", tr.tries())
	}
	if !slices.Contains(tr.events, dead1) || !slices.Contains(tr.events, dead2) {
		t.Fatalf("a dead leader was never tried: %v", tr.events)
	}
	tr.checkNoSpin(t)
}

// A node stepping down can still name itself as leader. That is worth a wait, a
// log line and another node, not an immediate retry.
func TestCallWaitsAfterASelfRedirect(t *testing.T) {
	nodes, addrs := startFakes(t, 2)
	nodes[0].setRole(false, "node1", addrs[0])
	nodes[1].setRole(true, "node2", addrs[1])

	for name, ctx := range map[string]context.Context{
		"deadline": deadline(t, 10*time.Second), "no deadline": context.Background(),
	} {
		t.Run(name, func(t *testing.T) {
			tr := newTrace(t, addrs, time.Millisecond)
			var err error
			lines := captureLog(t, func() { err = tr.call(ctx, nil) })
			if err != nil {
				t.Fatal(err)
			}
			if want := []string{addrs[0], waited, addrs[1]}; !slices.Equal(tr.events, want) {
				t.Fatalf("did %v, want %v", tr.events, want)
			}
			n := "1"
			if name == "no deadline" {
				n = "1/12"
			}
			want := fmt.Sprintf("client: PollJob attempt %s at %s: it names itself as leader; backoff 1ms, next %s",
				n, addrs[0], addrs[1])
			if len(lines) != 1 || lines[0] != want {
				t.Fatalf("logged:\n%s\nwant:\n%s", strings.Join(lines, "\n"), want)
			}
		})
	}
}

// With nowhere else to go, a node naming itself is retried only as fast as the
// real backoff allows.
func TestSelfRedirectDoesNotSpin(t *testing.T) {
	nodes, addrs := startFakes(t, 1)
	nodes[0].setRole(false, "node1", addrs[0])
	c := newTestClient(t, addrs)

	tries := 0
	err := c.Call(deadline(t, 700*time.Millisecond), "PollJob", func(ctx context.Context, cl pb.JobQueueClient) error {
		tries++
		_, err := cl.PollJob(ctx, &pb.PollJobRequest{})
		return err
	})
	if err == nil {
		t.Fatal("Call succeeded with no leader")
	}
	// Backoffs of 250 and 500 ms leave time for two tries.
	if tries > 2 {
		t.Fatalf("made %d tries in 700ms, want at most 2", tries)
	}
}

// Two stale nodes naming each other must neither spin nor trap the call: after
// one round it waits and moves on to the third node.
func TestCallEscapesNodesRedirectingToEachOther(t *testing.T) {
	nodes, addrs := startFakes(t, 3)
	nodes[0].setRole(false, "node2", addrs[1])
	nodes[1].setRole(false, "node1", addrs[0])
	nodes[2].setRole(true, "node3", addrs[2])
	tr := newTrace(t, addrs, time.Millisecond)

	if err := tr.call(deadline(t, 10*time.Second), nil); err != nil {
		t.Fatal(err)
	}
	if want := []string{addrs[0], addrs[1], waited, addrs[2]}; !slices.Equal(tr.events, want) {
		t.Fatalf("did %v, want %v", tr.events, want)
	}

	// The same two with no third node: tried past the limit, never without a
	// wait. Ended by the try count, not by a short deadline, so that a slow
	// machine makes as many tries as a fast one.
	tr = newTrace(t, addrs[:2], time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	const enough = 2 * maxAttempts
	err := tr.call(ctx, func(n int) {
		if n == enough {
			cancel()
		}
	})
	if err == nil {
		t.Fatal("Call succeeded with no leader")
	}
	if tr.tries() != enough {
		t.Fatalf("made %d tries, want %d", tr.tries(), enough)
	}
	tr.checkNoSpin(t)
}

// A call with a deadline ends at the deadline: not at 12 tries, and not later.
// The error gives the tries and the time, and still carries the last redirect,
// so the worker does not read it as "job already resolved".
func TestCallRetriesUntilTheDeadline(t *testing.T) {
	nodes, addrs := startFakes(t, 3)
	for _, n := range nodes {
		n.setRole(false, "", "")
	}
	// More quick tries than the limit, then a wait that outlasts the deadline.
	// So the deadline falls in a wait, and the last error is a redirect.
	tr := newTrace(t, addrs, 0)
	tr.c.backoff = func(n int) time.Duration {
		tr.events = append(tr.events, waited)
		if n > maxAttempts {
			return time.Minute
		}
		return time.Millisecond
	}

	const d = time.Second
	start := time.Now()
	err := tr.call(deadline(t, d), nil)
	elapsed := time.Since(start)
	// Far more slack than a slow machine needs, far less than the last wait.
	if elapsed < d || elapsed > d+10*time.Second {
		t.Fatalf("Call returned after %s, want about %s", elapsed, d)
	}
	if tr.tries() <= maxAttempts {
		t.Fatalf("made %d tries, want more than %d", tr.tries(), maxAttempts)
	}

	m := regexp.MustCompile(`^client: PollJob gave up after (\d+) attempts in (\S+): `).FindStringSubmatch(fmt.Sprint(err))
	if m == nil {
		t.Fatalf("error = %v, want the tries and the time", err)
	}
	if m[1] != fmt.Sprint(tr.tries()) {
		t.Fatalf("error counts %s tries, the test saw %d: %v", m[1], tr.tries(), err)
	}
	// The call starts its clock just after this test does.
	if spent, perr := time.ParseDuration(m[2]); perr != nil || spent < d/2 || spent > elapsed+time.Millisecond {
		t.Fatalf("error gives %s, want between %s and %s: %v", m[2], d/2, elapsed, err)
	}
	if _, ok := NotLeaderDetail(err); !ok {
		t.Fatalf("the last error's NotLeader detail was lost: %v", err)
	}
}

// A node that accepts the call and never answers must not hold it past the
// deadline.
func TestCallDeadlineCutsOffAHungNode(t *testing.T) {
	_, addrs := startFakes(t, 1)
	c := newTestClient(t, addrs)
	start := time.Now()
	err := c.Call(deadline(t, 500*time.Millisecond), "PollJob", func(ctx context.Context, _ pb.JobQueueClient) error {
		<-ctx.Done()
		return status.FromContextError(ctx.Err()).Err()
	})
	// Without the deadline, only the 5 s limit on one try would end it.
	if elapsed := time.Since(start); elapsed >= perAttemptTimeout {
		t.Fatalf("Call took %s", elapsed)
	}
	if status.Code(err) != codes.DeadlineExceeded || !strings.Contains(err.Error(), "gave up after 1 attempts") {
		t.Fatalf("error = %v", err)
	}
}

// PollJob and SendHeartbeat pass context.Background(), so without a try limit
// they would never return.
func TestCallWithoutDeadlineStopsAtTwelveTries(t *testing.T) {
	nodes, addrs := startFakes(t, 3)
	dead := mustFreeAddr(t)
	for name, leaderAddr := range map[string]string{"no leader known": "", "redirects to a dead leader": dead} {
		t.Run(name, func(t *testing.T) {
			for _, n := range nodes {
				n.setRole(false, "", leaderAddr)
			}
			tr := newTrace(t, addrs, time.Millisecond)
			err := tr.call(context.Background(), nil)
			if err == nil || !strings.HasPrefix(err.Error(), "client: PollJob gave up after 12 attempts in ") {
				t.Fatalf("error = %v, want it to give up after 12 attempts", err)
			}
			if tr.tries() != 12 {
				t.Fatalf("made %d tries, want 12", tr.tries())
			}
			tr.checkNoSpin(t)
		})
	}
}
