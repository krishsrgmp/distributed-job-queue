package cluster

import (
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
)

const (
	// retainSnapshots is how many snapshots to keep on disk. Two is enough to
	// roll back from a corrupt newest one.
	retainSnapshots = 2

	transportMaxPool = 3
	transportTimeout = 10 * time.Second

	// The defaults (8192 entries / 120s) are tuned for clusters where entries
	// are rare. Here every job dispatch is an entry, so a load test would push
	// the log far past that between snapshots. Snapshotting is cheap for us —
	// Snapshot copies under the queue lock and marshals outside Apply.
	snapshotThreshold = 1024
	snapshotInterval  = 30 * time.Second
)

// Config describes the local node. Addresses are not listed here because they
// come from the peer entry matching NodeID.
type Config struct {
	NodeID    string
	DataDir   string
	Peers     []Peer
	Bootstrap bool

	// LogOutput receives Raft's own logging. Defaults to os.Stderr; tests
	// point it at io.Discard.
	LogOutput io.Writer
}

// Node is a running Raft instance plus the resources it owns.
type Node struct {
	Raft  *raft.Raft
	Self  Peer
	Peers []Peer

	transport *raft.NetworkTransport
	boltStore *raftboltdb.BoltStore
}

// Start brings up Raft for the local node over the supplied FSM.
//
// Bootstrapping is guarded by HasExistingState so that --bootstrap can be left
// set on the same node across restarts: it takes effect exactly once, on a
// genuinely empty node, and is a no-op afterwards.
func Start(cfg Config, fsm raft.FSM) (*Node, error) {
	self, err := Find(cfg.Peers, cfg.NodeID)
	if err != nil {
		return nil, err
	}

	logOutput := cfg.LogOutput
	if logOutput == nil {
		logOutput = os.Stderr
	}

	raftDir := filepath.Join(cfg.DataDir, "raft")
	if err := os.MkdirAll(raftDir, 0o755); err != nil {
		return nil, fmt.Errorf("cluster: create %s: %w", raftDir, err)
	}

	// One BoltDB file backs both the log store and the stable store.
	boltStore, err := raftboltdb.New(raftboltdb.Options{Path: filepath.Join(raftDir, "raft.db")})
	if err != nil {
		return nil, fmt.Errorf("cluster: open raft log store: %w", err)
	}

	snapshots, err := raft.NewFileSnapshotStore(raftDir, retainSnapshots, logOutput)
	if err != nil {
		boltStore.Close()
		return nil, fmt.Errorf("cluster: open snapshot store: %w", err)
	}

	advertise, err := net.ResolveTCPAddr("tcp", self.RaftAddr)
	if err != nil {
		boltStore.Close()
		return nil, fmt.Errorf("cluster: resolve raft address %s: %w", self.RaftAddr, err)
	}
	transport, err := raft.NewTCPTransport(self.RaftAddr, advertise, transportMaxPool, transportTimeout, logOutput)
	if err != nil {
		boltStore.Close()
		return nil, fmt.Errorf("cluster: listen on %s: %w", self.RaftAddr, err)
	}

	rc := raft.DefaultConfig()
	rc.LocalID = self.ID
	rc.SnapshotThreshold = snapshotThreshold
	rc.SnapshotInterval = snapshotInterval
	rc.LogOutput = logOutput

	r, err := raft.NewRaft(rc, fsm, boltStore, boltStore, snapshots, transport)
	if err != nil {
		transport.Close()
		boltStore.Close()
		return nil, fmt.Errorf("cluster: start raft: %w", err)
	}

	node := &Node{Raft: r, Self: self, Peers: cfg.Peers, transport: transport, boltStore: boltStore}

	hasState, err := raft.HasExistingState(boltStore, boltStore, snapshots)
	if err != nil {
		node.Shutdown()
		return nil, fmt.Errorf("cluster: check existing state: %w", err)
	}

	switch {
	case cfg.Bootstrap && !hasState:
		log.Printf("cluster: bootstrapping a new %d-node cluster", len(cfg.Peers))
		f := r.BootstrapCluster(raft.Configuration{Servers: Servers(cfg.Peers)})
		if err := f.Error(); err != nil {
			node.Shutdown()
			return nil, fmt.Errorf("cluster: bootstrap: %w", err)
		}
	case cfg.Bootstrap:
		log.Printf("cluster: --bootstrap ignored, node %s already has state", self.ID)
	default:
		log.Printf("cluster: node %s joining existing cluster", self.ID)
	}

	log.Printf("cluster: node %s raft=%s grpc=%s data=%s", self.ID, self.RaftAddr, self.GRPCAddr, cfg.DataDir)
	return node, nil
}

// Shutdown stops Raft and releases the transport and log store. It is safe to
// call on a partially constructed node.
func (n *Node) Shutdown() error {
	var firstErr error
	note := func(err error) {
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}

	if n.Raft != nil {
		note(n.Raft.Shutdown().Error())
	}
	if n.transport != nil {
		note(n.transport.Close())
	}
	if n.boltStore != nil {
		note(n.boltStore.Close())
	}
	return firstErr
}

// IsLeader reports whether this node currently believes it leads the cluster.
//
// Note that this goes true the moment an election is won, which is earlier than
// you might expect: entries from previous terms may still be replaying into the
// FSM. Anything that reads queue state directly rather than going through the
// log should wait for Barrier first.
func (n *Node) IsLeader() bool {
	return n.Raft.State() == raft.Leader
}

// Barrier blocks until the FSM has applied every entry that preceded the call.
//
// Winning an election says nothing about how far the local FSM has caught up.
// A fresh leader can be serving while its queue is still being rebuilt from the
// log, so any decision made by reading the queue directly — resetting
// heartbeats on promotion, above all — must wait for this first or it will act
// on a partially restored view.
//
// Only meaningful on the leader; returns raft.ErrNotLeader elsewhere.
func (n *Node) Barrier(timeout time.Duration) error {
	return n.Raft.Barrier(timeout).Error()
}
