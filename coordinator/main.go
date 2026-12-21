// Command coordinator runs one node of the job-queue cluster.
//
// Three of these form a Raft group. Only the leader dispatches jobs; followers
// replicate its decisions and stand ready to take over. Every state change
// reaches the queue through the Raft log (see internal/fsm) — the handlers here
// only translate worker RPCs into commands and back.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/hashicorp/raft"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"job-queue/internal/cluster"
	"job-queue/internal/fsm"
	"job-queue/internal/queue"
	"job-queue/internal/store"
	pb "job-queue/proto"
)

const (
	// watchdogInterval is how often the leader scans for RUNNING jobs that have
	// gone quiet, and heartbeatTimeout is how long a job may go without a
	// heartbeat before it's presumed abandoned by its worker.
	watchdogInterval = 5 * time.Second
	heartbeatTimeout = 10 * time.Second

	// applyTimeout bounds how long a handler waits for its command to be
	// committed and applied across the cluster.
	applyTimeout = 5 * time.Second

	// barrierTimeout bounds how long a fresh leader waits for its FSM to finish
	// replaying before it acts on queue state directly.
	barrierTimeout = 10 * time.Second
)

// server implements pb.JobQueueServer on top of the Raft node.
//
// It holds the queue directly as well, for the three things that deliberately
// bypass replication: recording heartbeats, the poll pre-check, and the stale
// scan. All of those are leader-local by design.
type server struct {
	pb.UnimplementedJobQueueServer
	node *cluster.Node
	q    *queue.Queue

	// grpcAddrs translates a Raft identity into the address a worker should
	// dial. Raft only knows about Raft addresses, which are useless to a
	// worker, so redirects are built from this static map of the peer list.
	grpcAddrs map[raft.ServerID]string

	// ready is set once this node, as leader, has caught its FSM up with the
	// log and reset heartbeats (see watchLeadership), and cleared when it
	// loses leadership. SendHeartbeat checks a worker's attempt against the
	// local queue without going through Raft, so until the FSM has applied
	// the previous term's entries it could see a job as PENDING on an older
	// attempt and wrongly reject a valid lease, and the worker would drop its
	// job. Raft commands need no such gate: Apply runs after every earlier
	// entry by construction.
	ready atomic.Bool
}

// leaderHint reports the current leader's Raft id and the gRPC address workers
// should use. Both are empty while an election is in progress.
func (s *server) leaderHint() (string, string) {
	_, id := s.node.Raft.LeaderWithID()
	if id == "" {
		return "", ""
	}
	addr, ok := s.grpcAddrs[id]
	if !ok {
		// Only reachable if the cluster contains a node absent from our peer
		// list, which the static configuration should make impossible.
		log.Printf("coordinator: WARNING — leader %q is not in the peer list; cannot redirect", id)
	}
	return string(id), addr
}

// notLeaderErr builds the redirect returned to a worker that reached the wrong
// coordinator. The leader's address rides along as a NotLeader detail so the
// worker can retry against the right node instead of merely backing off.
func (s *server) notLeaderErr() error {
	id, addr := s.leaderHint()

	msg := "not leader"
	if addr != "" {
		msg = fmt.Sprintf("not leader; current leader is %s at %s", id, addr)
	} else {
		msg = "not leader; no leader elected yet, retry shortly"
	}

	st := status.New(codes.FailedPrecondition, msg)
	detailed, err := st.WithDetails(&pb.NotLeader{LeaderId: id, LeaderAddr: addr})
	if err != nil {
		// Attaching details can only fail on a marshalling problem; the plain
		// status still tells the worker not to treat this as a hard failure.
		log.Printf("coordinator: WARNING — could not attach NotLeader detail: %v", err)
		return st.Err()
	}
	return detailed.Err()
}

// leaderInterceptor rejects worker RPCs on any node that is not the leader.
//
// One interceptor rather than the same check pasted into five handlers. It is
// necessary but not sufficient: leadership can be lost between this check and
// the raft.Apply that follows, so the handlers also map raft.ErrNotLeader to
// the same redirect (see raftErr).
func leaderInterceptor(s *server) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if !s.node.IsLeader() {
			return nil, s.notLeaderErr()
		}
		return handler(ctx, req)
	}
}

// apply proposes a command and waits for it to be committed and applied.
//
// Two layers of failure are possible and mean different things. An error from
// the future itself is a Raft problem — most often that this node is not the
// leader. A value of type error in the response is a domain outcome computed
// identically by every replica, and maps to the same gRPC codes as before.
func (s *server) apply(data []byte, id string) (any, error) {
	future := s.node.Raft.Apply(data, applyTimeout)
	if err := future.Error(); err != nil {
		return nil, s.raftErr(err)
	}
	if err, ok := future.Response().(error); ok {
		if errors.Is(err, queue.ErrStaleAttempt) {
			log.Printf("coordinator: rejected stale report for job id=%s: %v", id, err)
		}
		return nil, grpcErrFromQueue(err, id)
	}
	return future.Response(), nil
}

// SubmitJob enqueues a new PENDING job. run_after is a unix timestamp in
// seconds; 0 (or any value in the past) makes the job immediately eligible.
func (s *server) SubmitJob(_ context.Context, req *pb.SubmitJobRequest) (*pb.SubmitJobResponse, error) {
	if len(req.Payload) == 0 {
		return nil, status.Error(codes.InvalidArgument, "payload is required")
	}
	if len(req.IdempotencyKey) > maxIdempotencyKey {
		return nil, status.Errorf(codes.InvalidArgument, "idempotency_key is %d bytes; the limit is %d",
			len(req.IdempotencyKey), maxIdempotencyKey)
	}

	// The id is generated here, before the command is proposed, so that every
	// replica applying this entry inserts the same job.
	data, id, err := fsm.EncodeSubmit(req.Payload, req.RunAfter, req.IdempotencyKey)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "%v", err)
	}
	resp, err := s.apply(data, id)
	if err != nil {
		return nil, err
	}
	res, ok := resp.(*fsm.SubmitResult)
	if !ok {
		return nil, status.Errorf(codes.Internal, "submit returned unexpected result %T", resp)
	}

	// Answer with the job Apply resolved to. For a deduplicated retry that is
	// the job the first submit created, and the id generated above is unused.
	if res.Deduplicated {
		log.Printf("coordinator: deduplicated submit key=%q -> existing job id=%s", req.IdempotencyKey, res.Job.Id)
	} else {
		log.Printf("coordinator: submitted job id=%s payload=%q run_after=%d key=%q",
			res.Job.Id, req.Payload, req.RunAfter, req.IdempotencyKey)
	}
	return &pb.SubmitJobResponse{Id: res.Job.Id, Deduplicated: res.Deduplicated}, nil
}

// maxFailureReason bounds the reason a FailJob stores on the job.
const maxFailureReason = 512

// truncateUTF8 cuts s to at most n bytes without splitting a multi-byte
// character, so a stored reason is always valid UTF-8 (which proto3 strings
// require).
func truncateUTF8(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// maxIdempotencyKey bounds a client's key. Keys live in every job row and every
// snapshot for good, so an unbounded one would be a way to bloat both.
const maxIdempotencyKey = 256

// PollJob transitions the next eligible job to RUNNING and returns it.
func (s *server) PollJob(_ context.Context, _ *pb.PollJobRequest) (*pb.PollJobResponse, error) {
	// Idle workers poll every couple of seconds. Without this read-only
	// pre-check each of those polls would append a Raft entry that dispatches
	// nothing, and the log would grow whether or not there was any work.
	//
	// Guarded by the leader check so a follower still falls through to Apply
	// and gets a proper not-leader answer rather than a misleading NotFound.
	if s.node.IsLeader() && !s.q.HasEligible(time.Now().Unix()) {
		return nil, status.Error(codes.NotFound, "no pending job available")
	}

	data, err := fsm.EncodePoll()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "%v", err)
	}
	resp, err := s.apply(data, "")
	if err != nil {
		return nil, err
	}

	job, ok := resp.(*pb.Job)
	if !ok {
		return nil, status.Errorf(codes.Internal, "poll returned unexpected result %T", resp)
	}

	log.Printf("coordinator: dispatched job id=%s payload=%q attempt=%d", job.Id, job.Payload, job.Attempt)
	return &pb.PollJobResponse{Job: job}, nil
}

// CompleteJob marks a job done across the cluster, on behalf of the attempt
// the worker was dispatched with. FSM.Apply rejects it if that attempt is no
// longer the job's current one.
func (s *server) CompleteJob(_ context.Context, req *pb.CompleteJobRequest) (*pb.CompleteJobResponse, error) {
	if req.Id == "" {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	if req.Attempt <= 0 {
		return nil, errNoAttempt
	}

	data, err := fsm.EncodeComplete(req.Id, req.Attempt)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "%v", err)
	}
	if _, err := s.apply(data, req.Id); err != nil {
		return nil, err
	}

	log.Printf("coordinator: completed job id=%s attempt=%d", req.Id, req.Attempt)
	return &pb.CompleteJobResponse{}, nil
}

// FailJob records a failed attempt and applies exponential backoff. Like
// CompleteJob, it is fenced by the worker's attempt.
func (s *server) FailJob(_ context.Context, req *pb.FailJobRequest) (*pb.FailJobResponse, error) {
	if req.Id == "" {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	if req.Attempt <= 0 {
		return nil, errNoAttempt
	}

	// The reason is stored on the job in every replica and every snapshot, so
	// it is bounded rather than taken at whatever length a worker sends.
	data, err := fsm.EncodeFail(req.Id, req.Attempt, truncateUTF8(req.Reason, maxFailureReason))
	if err != nil {
		return nil, status.Errorf(codes.Internal, "%v", err)
	}
	if _, err := s.apply(data, req.Id); err != nil {
		return nil, err
	}

	log.Printf("coordinator: failed job id=%s attempt=%d reason=%q", req.Id, req.Attempt, req.Reason)
	return &pb.FailJobResponse{}, nil
}

// SendHeartbeat records that a worker is still processing a RUNNING job.
//
// This is the one worker RPC that never touches Raft. Heartbeats are
// high-volume ephemeral liveness signals, not durable state worth replicating,
// so they only update the leader's in-memory map. The cost of that choice is
// paid at failover: a new leader has no heartbeat history, which is why gaining
// leadership resets every RUNNING job's deadline (see watchLeadership).
func (s *server) SendHeartbeat(_ context.Context, req *pb.SendHeartbeatRequest) (*pb.SendHeartbeatResponse, error) {
	if req.Id == "" {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	if req.Attempt <= 0 {
		return nil, errNoAttempt
	}
	if !s.node.IsLeader() {
		return nil, s.notLeaderErr()
	}
	if !s.ready.Load() {
		// Transient by design: the client retries Unavailable, and the worker
		// keeps working rather than treating it as losing the job.
		return nil, status.Error(codes.Unavailable, "leader is catching up with the log; retry shortly")
	}

	if err := s.q.Heartbeat(req.Id, req.Attempt); err != nil {
		if errors.Is(err, queue.ErrStaleAttempt) {
			log.Printf("coordinator: rejected stale heartbeat for job id=%s: %v", req.Id, err)
		}
		return nil, grpcErrFromQueue(err, req.Id)
	}
	return &pb.SendHeartbeatResponse{}, nil
}

// errNoAttempt rejects a report that carries no attempt. Attempts start at 1,
// so 0 can only come from a worker built before fencing existed.
var errNoAttempt = status.Error(codes.InvalidArgument,
	"attempt is required: send the attempt PollJob returned with the job")

// grpcErrFromQueue maps domain errors to gRPC status codes.
func grpcErrFromQueue(err error, id string) error {
	switch {
	case errors.Is(err, queue.ErrNoJobAvailable):
		return status.Error(codes.NotFound, "no pending job available")
	case errors.Is(err, queue.ErrJobNotFound):
		return status.Errorf(codes.NotFound, "job %q not found", id)
	case errors.Is(err, queue.ErrBadTransition):
		return status.Errorf(codes.FailedPrecondition, "job %q is not in RUNNING state", id)
	case errors.Is(err, queue.ErrIdempotencyConflict):
		return status.Errorf(codes.AlreadyExists, "%v", err)
	case errors.Is(err, queue.ErrStaleAttempt):
		// FailedPrecondition, not Aborted: the client retries Aborted, and a
		// superseded lease will never become current again.
		return status.Errorf(codes.FailedPrecondition, "job %q: %v", id, err)
	default:
		return status.Errorf(codes.Internal, "queue error: %v", err)
	}
}

// raftErr maps replication failures to gRPC status codes.
//
// The not-leader cases return the same NotLeader redirect the interceptor does.
// They are reachable despite that check because leadership can be lost in the
// window between it and the command being committed.
func (s *server) raftErr(err error) error {
	switch {
	case errors.Is(err, raft.ErrNotLeader),
		errors.Is(err, raft.ErrLeadershipLost),
		errors.Is(err, raft.ErrLeadershipTransferInProgress):
		return s.notLeaderErr()
	case errors.Is(err, raft.ErrRaftShutdown):
		return status.Error(codes.Unavailable, "coordinator is shutting down")
	case errors.Is(err, raft.ErrEnqueueTimeout):
		return status.Error(codes.DeadlineExceeded, "timed out replicating the command")
	default:
		return status.Errorf(codes.Internal, "replication failed: %v", err)
	}
}

// watchLeadership reacts to this node gaining or losing leadership.
//
// Gaining it is the interesting case. Heartbeats are not replicated, so a fresh
// leader knows which jobs are RUNNING but nothing about which workers are still
// alive — every one of them would look abandoned on the first watchdog tick.
// Resetting the deadlines gives each worker one full heartbeatTimeout window to
// check in before anything is reclaimed.
func (s *server) watchLeadership(stop <-chan struct{}) {
	leaderCh := s.node.Raft.LeaderCh()
	for {
		select {
		case <-stop:
			return
		case isLeader := <-leaderCh:
			if !isLeader {
				s.ready.Store(false)
				log.Printf("coordinator: lost leadership — standing by as a follower")
				continue
			}

			// Winning the election does not mean the FSM has caught up —
			// entries from earlier terms may still be replaying. Resetting
			// heartbeats before that finishes would only cover the jobs
			// restored so far, and the rest would look abandoned. Wait for the
			// FSM to catch up so the reset sees every RUNNING job.
			if err := s.node.Barrier(barrierTimeout); err != nil {
				log.Printf("coordinator: WARNING — FSM catch-up barrier failed: %v; "+
					"resetting heartbeats against a possibly incomplete queue", err)
			}

			n := s.q.ResetHeartbeats(time.Now())
			// Open the heartbeat gate even if the barrier failed, as the reset
			// above already does: leaving it shut would turn every heartbeat
			// away, and the watchdog would then reclaim every running job.
			s.ready.Store(true)
			log.Printf("coordinator: became leader — reset heartbeats for %d running job(s), "+
				"workers have %s to check in", n, heartbeatTimeout)
		}
	}
}

// watchStaleJobs requeues RUNNING jobs whose worker has stopped sending
// heartbeats, presuming the worker crashed or lost connectivity.
//
// Leader-only: the stale set is derived from the leader's local heartbeat map,
// which followers do not have. The decision therefore travels through the log
// as an explicit list of ids rather than being recomputed per node.
func (s *server) watchStaleJobs(stop <-chan struct{}) {
	ticker := time.NewTicker(watchdogInterval)
	defer ticker.Stop()

	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
		}

		if !s.node.IsLeader() {
			continue
		}
		stale := s.q.StaleRunningJobs(heartbeatTimeout)
		if len(stale) == 0 {
			continue
		}

		data, err := fsm.EncodeRequeueStale(stale)
		if err != nil {
			log.Printf("coordinator: WARNING — could not encode requeue command: %v", err)
			continue
		}
		resp, err := s.apply(data, "")
		if err != nil {
			// Losing leadership mid-tick is normal; the next leader will
			// rescan after its own grace window.
			log.Printf("coordinator: WARNING — could not requeue stale jobs: %v", err)
			continue
		}

		res, ok := resp.(*fsm.RequeueResult)
		if !ok {
			log.Printf("coordinator: WARNING — requeue returned unexpected result %T", resp)
			continue
		}
		if len(res.Requeued) > 0 {
			log.Printf("coordinator: requeued %d job(s) with no heartbeat for %s+: %v",
				len(res.Requeued), heartbeatTimeout, res.Requeued)
		}
		for _, id := range res.Failed {
			reason := "(reason unavailable)"
			if job, err := s.q.Get(id); err == nil {
				reason = job.FailureReason
			}
			log.Printf("coordinator: job %s PERMANENTLY_FAILED: %s", id, reason)
		}
	}
}

func main() {
	nodeID := flag.String("node-id", "", "this node's id; must appear in --peers")
	peersSpec := flag.String("peers", "", "cluster topology: id=grpcAddr@raftAddr,... (identical on every node)")
	dataDir := flag.String("data-dir", "", "directory for this node's database and raft state (default data/<node-id>)")
	bootstrap := flag.Bool("bootstrap", false, "bootstrap a new cluster from --peers; takes effect only on a node with no existing state")
	flag.Parse()

	if *nodeID == "" {
		log.Fatalf("coordinator: --node-id is required")
	}
	peers, err := cluster.ParsePeers(*peersSpec)
	if err != nil {
		log.Fatalf("coordinator: %v", err)
	}
	self, err := cluster.Find(peers, *nodeID)
	if err != nil {
		log.Fatalf("coordinator: %v", err)
	}

	dir := *dataDir
	if dir == "" {
		dir = filepath.Join("data", *nodeID)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		log.Fatalf("coordinator: create data dir %s: %v", dir, err)
	}

	// ── Store ─────────────────────────────────────────────────────────────────
	// Each node keeps its own database. It is a mirror of this node's FSM, not
	// the recovery source — that is the Raft log and its snapshots, which is
	// why there is no longer any replay-from-SQLite step at startup.
	dbPath := filepath.Join(dir, "jobs.db")
	st, err := store.Open(dbPath)
	if err != nil {
		log.Fatalf("coordinator: open store: %v", err)
	}
	log.Printf("coordinator: opened database %q", dbPath)

	// ── Replicated state machine ──────────────────────────────────────────────
	q := queue.New()
	node, err := cluster.Start(cluster.Config{
		NodeID:    *nodeID,
		DataDir:   dir,
		Peers:     peers,
		Bootstrap: *bootstrap,
	}, fsm.New(q, st))
	if err != nil {
		st.Close()
		log.Fatalf("coordinator: %v", err)
	}

	srv := &server{node: node, q: q, grpcAddrs: cluster.GRPCAddrs(peers)}

	stop := make(chan struct{})
	go srv.watchLeadership(stop)
	go srv.watchStaleJobs(stop)

	// ── gRPC server ───────────────────────────────────────────────────────────
	lis, err := net.Listen("tcp", self.GRPCAddr)
	if err != nil {
		node.Shutdown()
		st.Close()
		log.Fatalf("coordinator: listen on %s: %v", self.GRPCAddr, err)
	}

	grpcServer := grpc.NewServer(grpc.UnaryInterceptor(leaderInterceptor(srv)))
	pb.RegisterJobQueueServer(grpcServer, srv)

	serveErr := make(chan error, 1)
	go func() { serveErr <- grpcServer.Serve(lis) }()
	log.Printf("coordinator: node %s serving gRPC on %s", *nodeID, self.GRPCAddr)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	select {
	case received := <-sig:
		log.Printf("coordinator: received %s, shutting down", received)
	case err := <-serveErr:
		log.Printf("coordinator: gRPC server stopped: %v", err)
	}

	// Shutdown order matters. Stop accepting RPCs, then stop Raft so no further
	// entries are applied, and only then close the database — closing it while
	// the FSM could still be applying would trip the persist-failure path and
	// take the process down with a spurious fatal error.
	close(stop)
	grpcServer.GracefulStop()
	if err := node.Shutdown(); err != nil {
		log.Printf("coordinator: WARNING — raft shutdown: %v", err)
	}
	if err := st.Close(); err != nil {
		log.Printf("coordinator: WARNING — closing store: %v", err)
	}
	log.Printf("coordinator: stopped")
}
