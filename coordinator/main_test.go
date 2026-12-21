package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"job-queue/internal/cluster"
	"job-queue/internal/fsm"
	"job-queue/internal/queue"
	"job-queue/internal/store"
	pb "job-queue/proto"
)

// A worker's failure reason is stored on the job, so it is bounded, and the
// cut must never split a multi-byte character (proto3 strings must be valid
// UTF-8, or marshalling the job fails).
func TestTruncateUTF8(t *testing.T) {
	if got := truncateUTF8("short", 512); got != "short" {
		t.Fatalf("short reason changed: %q", got)
	}

	long := strings.Repeat("a", 600)
	if got := truncateUTF8(long, 512); len(got) != 512 {
		t.Fatalf("ASCII reason cut to %d bytes, want 512", len(got))
	}

	// "é" is 2 bytes. 511 ASCII bytes then "é" puts byte 512 mid-character.
	split := strings.Repeat("a", 511) + "é" + "tail"
	got := truncateUTF8(split, 512)
	if !utf8.ValidString(got) {
		t.Fatalf("cut produced invalid UTF-8: % x", got[len(got)-4:])
	}
	if len(got) != 511 {
		t.Fatalf("cut to %d bytes, want 511 (before the split character)", len(got))
	}
}

// startServer runs a one-node cluster and returns its server once it leads.
func startServer(t *testing.T) *server {
	t.Helper()
	port := func() int {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("reserve port: %v", err)
		}
		defer l.Close()
		return l.Addr().(*net.TCPAddr).Port
	}
	peers, err := cluster.ParsePeers(fmt.Sprintf("node1=127.0.0.1:%d@127.0.0.1:%d", port(), port()))
	if err != nil {
		t.Fatalf("ParsePeers: %v", err)
	}

	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "jobs.db"))
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { st.Close() })
	q := queue.New()
	node, err := cluster.Start(cluster.Config{
		NodeID: "node1", DataDir: dir, Peers: peers, Bootstrap: true, LogOutput: io.Discard,
	}, fsm.New(q, st))
	if err != nil {
		t.Fatalf("cluster.Start: %v", err)
	}
	t.Cleanup(func() { node.Shutdown() }) // runs before the store closes

	deadline := time.Now().Add(15 * time.Second)
	for !node.IsLeader() {
		if time.Now().After(deadline) {
			t.Fatal("node did not become leader within 15s")
		}
		time.Sleep(20 * time.Millisecond)
	}
	return &server{node: node, q: q, grpcAddrs: cluster.GRPCAddrs(peers)}
}

// The dispatch line carries the attempt being dispatched. When no worker logs
// receiving a job, it is the only record of which attempt that was.
func TestPollJobLogsTheDispatchedAttempt(t *testing.T) {
	s := startServer(t)
	ctx := context.Background()
	sub, err := s.SubmitJob(ctx, &pb.SubmitJobRequest{Payload: []byte("p")})
	if err != nil {
		t.Fatalf("SubmitJob: %v", err)
	}

	for attempt := 1; attempt <= 2; attempt++ {
		var buf bytes.Buffer
		out := log.Writer()
		log.SetOutput(&buf)
		resp, err := s.PollJob(ctx, &pb.PollJobRequest{})
		log.SetOutput(out)
		if err != nil {
			t.Fatalf("PollJob %d: %v", attempt, err)
		}
		if resp.Job.Attempt != int32(attempt) {
			t.Fatalf("poll %d dispatched attempt %d", attempt, resp.Job.Attempt)
		}
		want := fmt.Sprintf("coordinator: dispatched job id=%s payload=\"p\" attempt=%d\n", sub.Id, attempt)
		if !strings.HasSuffix(buf.String(), want) {
			t.Fatalf("poll %d logged %q, want it to end %q", attempt, buf.String(), want)
		}

		// Reclaim the job, so the next poll dispatches it again.
		data, err := fsm.EncodeRequeueStale([]string{sub.Id})
		if err != nil {
			t.Fatalf("EncodeRequeueStale: %v", err)
		}
		if _, err := s.apply(data, ""); err != nil {
			t.Fatalf("requeue: %v", err)
		}
	}
}
