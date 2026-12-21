package cluster

import (
	"database/sql"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"job-queue/internal/fsm"
	"job-queue/internal/queue"
	"job-queue/internal/store"
	pb "job-queue/proto"
)

// freePort asks the kernel for an unused port. There is a race between closing
// the listener and Raft binding it, but it is small and beats hardcoding ports
// that collide with a developer's running cluster.
func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve port: %v", err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

// singleNodeSpec builds a one-entry peer list. A single-node cluster reaches
// quorum by itself, which is what makes it a good first proof that the Raft
// plumbing works before three nodes are involved.
func singleNodeSpec(t *testing.T) string {
	t.Helper()
	return fmt.Sprintf("node1=127.0.0.1:%d@127.0.0.1:%d", freePort(t), freePort(t))
}

// startNode brings up a node over a fresh queue and the store at dataDir.
func startNode(t *testing.T, spec, dataDir string) (*Node, *queue.Queue, *store.Store) {
	t.Helper()

	peers, err := ParsePeers(spec)
	if err != nil {
		t.Fatalf("ParsePeers: %v", err)
	}
	st, err := store.Open(filepath.Join(dataDir, "jobs.db"))
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	q := queue.New()

	node, err := Start(Config{
		NodeID:    "node1",
		DataDir:   dataDir,
		Peers:     peers,
		Bootstrap: true,
		LogOutput: io.Discard,
	}, fsm.New(q, st))
	if err != nil {
		st.Close()
		t.Fatalf("Start: %v", err)
	}
	return node, q, st
}

// waitForLeader waits for the election AND for the FSM to finish replaying.
//
// Both halves are needed. IsLeader goes true as soon as the election is won,
// while entries from previous terms may still be applying, so a test that read
// queue state at that point would intermittently see an empty queue. Barrier
// closes that gap — and production does the same thing on promotion before it
// resets heartbeats.
func waitForLeader(t *testing.T, n *Node) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if n.IsLeader() {
			if err := n.Barrier(10 * time.Second); err != nil {
				t.Fatalf("barrier after becoming leader: %v", err)
			}
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("node did not become leader within the deadline (state=%s)", n.Raft.State())
}

// applyCmd proposes a command and returns Apply's result, failing the test on
// any replication error.
func applyCmd(t *testing.T, n *Node, data []byte, err error) any {
	t.Helper()
	if err != nil {
		t.Fatalf("encode command: %v", err)
	}
	f := n.Raft.Apply(data, 5*time.Second)
	if err := f.Error(); err != nil {
		t.Fatalf("raft apply: %v", err)
	}
	return f.Response()
}

func dbRows(t *testing.T, dataDir string) map[string]string {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+filepath.Join(dataDir, "jobs.db")+"?mode=ro&_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()

	rows, err := db.Query(`SELECT id, status, retry_count, run_after FROM jobs`)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer rows.Close()

	out := map[string]string{}
	for rows.Next() {
		var (
			id                      string
			status, retry, runAfter int64
		)
		if err := rows.Scan(&id, &status, &retry, &runAfter); err != nil {
			t.Fatalf("scan: %v", err)
		}
		out[id] = fmt.Sprintf("status=%d retry=%d run_after=%d", status, retry, runAfter)
	}
	return out
}

func queueRows(t *testing.T, q *queue.Queue) map[string]string {
	t.Helper()
	jobs, _ := q.Export()
	out := make(map[string]string, len(jobs))
	for _, j := range jobs {
		out[j.Id] = fmt.Sprintf("status=%d retry=%d run_after=%d", int32(j.Status), j.RetryCount, j.RunAfter)
	}
	return out
}

// The Stage 3 acceptance check: a single-node cluster elects itself, applies
// commands end to end, and — after a full restart — rebuilds its state from the
// Raft log with the database still matching.
func TestSingleNodeClusterSurvivesRestart(t *testing.T) {
	dataDir := t.TempDir()
	spec := singleNodeSpec(t)

	node, q, st := startNode(t, spec, dataDir)
	waitForLeader(t, node)

	// Submit two jobs, dispatch one, complete it.
	submitData, submittedID, err := fsm.EncodeSubmit([]byte("first"), 0, "")
	applyCmd(t, node, submitData, err)
	secondData, secondID, err := fsm.EncodeSubmit([]byte("second"), 0, "")
	applyCmd(t, node, secondData, err)

	pollData, err := fsm.EncodePoll()
	polled, ok := applyCmd(t, node, pollData, err).(*pb.Job)
	if !ok || polled.Id != submittedID {
		t.Fatalf("poll returned %v, want the first submitted job %s", polled, submittedID)
	}

	completeData, err := fsm.EncodeComplete(submittedID, polled.Attempt)
	applyCmd(t, node, completeData, err)

	before := queueRows(t, q)
	if diskBefore := dbRows(t, dataDir); len(diskBefore) != 2 {
		t.Fatalf("expected 2 rows on disk before restart, got %v", diskBefore)
	}

	// ── Restart ───────────────────────────────────────────────────────────────
	if err := node.Shutdown(); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("store.Close: %v", err)
	}

	// Fresh queue: nothing is loaded from SQLite any more, so everything below
	// must have come back through the Raft log.
	restarted, q2, st2 := startNode(t, spec, dataDir)
	defer func() {
		restarted.Shutdown()
		st2.Close()
	}()
	waitForLeader(t, restarted)

	after := queueRows(t, q2)
	if len(after) != len(before) {
		t.Fatalf("replayed %d jobs, want %d", len(after), len(before))
	}
	for id, want := range before {
		if after[id] != want {
			t.Fatalf("job %s after restart = %q, want %q", id, after[id], want)
		}
	}

	// And the invariant: this node's database matches its FSM.
	if disk := dbRows(t, dataDir); len(disk) != len(after) {
		t.Fatalf("database has %d rows, FSM has %d", len(disk), len(after))
	} else {
		for id, want := range after {
			if disk[id] != want {
				t.Fatalf("job %s: database says %q, FSM says %q", id, disk[id], want)
			}
		}
	}

	// The still-pending job must be dispatchable after the restart.
	pollAgain, err := fsm.EncodePoll()
	job, ok := applyCmd(t, restarted, pollAgain, err).(*pb.Job)
	if !ok {
		t.Fatal("poll after restart returned no job; the pending job did not survive")
	}
	if job.Id != secondID {
		t.Fatalf("poll after restart returned %s, want the untouched job %s", job.Id, secondID)
	}
}

// --bootstrap is left set on the same node across restarts by the start script,
// so it must be idempotent rather than re-forming the cluster every time.
func TestBootstrapIsIgnoredOnANodeWithExistingState(t *testing.T) {
	dataDir := t.TempDir()
	spec := singleNodeSpec(t)

	node, _, st := startNode(t, spec, dataDir)
	waitForLeader(t, node)

	data, id, err := fsm.EncodeSubmit([]byte("payload"), 0, "")
	applyCmd(t, node, data, err)

	node.Shutdown()
	st.Close()

	// Start again with Bootstrap still true.
	again, q2, st2 := startNode(t, spec, dataDir)
	defer func() {
		again.Shutdown()
		st2.Close()
	}()
	waitForLeader(t, again)

	if _, err := q2.Get(id); err != nil {
		t.Fatalf("job %s lost across a restart with --bootstrap still set: %v", id, err)
	}
}

// A node whose id is absent from the peer list must fail at startup with a
// clear message rather than coming up isolated.
func TestStartRejectsUnknownNodeID(t *testing.T) {
	peers, err := ParsePeers(singleNodeSpec(t))
	if err != nil {
		t.Fatalf("ParsePeers: %v", err)
	}
	dataDir := t.TempDir()
	st, err := store.Open(filepath.Join(dataDir, "jobs.db"))
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()

	_, err = Start(Config{
		NodeID:    "node-typo",
		DataDir:   dataDir,
		Peers:     peers,
		LogOutput: io.Discard,
	}, fsm.New(queue.New(), st))
	if err == nil {
		t.Fatal("Start succeeded with an unknown node id")
	}
}
