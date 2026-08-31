package cluster

import (
	"strings"
	"testing"

	"github.com/hashicorp/raft"
)

const threeNodes = "node1=127.0.0.1:50051@127.0.0.1:51051," +
	"node2=127.0.0.1:50052@127.0.0.1:51052," +
	"node3=127.0.0.1:50053@127.0.0.1:51053"

func TestParsePeersReadsFullTopology(t *testing.T) {
	peers, err := ParsePeers(threeNodes)
	if err != nil {
		t.Fatalf("ParsePeers: %v", err)
	}
	if len(peers) != 3 {
		t.Fatalf("got %d peers, want 3", len(peers))
	}

	// Order must be preserved: every bootstrapping node has to build the same
	// raft.Configuration.
	for i, want := range []string{"node1", "node2", "node3"} {
		if string(peers[i].ID) != want {
			t.Fatalf("peers[%d].ID = %q, want %q", i, peers[i].ID, want)
		}
	}
	if peers[1].GRPCAddr != "127.0.0.1:50052" || peers[1].RaftAddr != "127.0.0.1:51052" {
		t.Fatalf("node2 addresses wrong: grpc=%q raft=%q", peers[1].GRPCAddr, peers[1].RaftAddr)
	}
}

func TestParsePeersToleratesWhitespace(t *testing.T) {
	peers, err := ParsePeers("  node1 = 127.0.0.1:50051 @ 127.0.0.1:51051 , node2=127.0.0.1:50052@127.0.0.1:51052 ")
	if err != nil {
		t.Fatalf("ParsePeers: %v", err)
	}
	if len(peers) != 2 || peers[0].GRPCAddr != "127.0.0.1:50051" {
		t.Fatalf("whitespace not trimmed: %+v", peers)
	}
}

func TestParsePeersRejectsBadInput(t *testing.T) {
	cases := map[string]struct{ spec, wantSubstring string }{
		"empty":            {"", "empty"},
		"missing equals":   {"node1:127.0.0.1:50051", "id=grpcAddr@raftAddr"},
		"missing at":       {"node1=127.0.0.1:50051", "id=grpcAddr@raftAddr"},
		"empty id":         {"=127.0.0.1:50051@127.0.0.1:51051", "empty id"},
		"duplicate id":     {"n=127.0.0.1:1@127.0.0.1:2,n=127.0.0.1:3@127.0.0.1:4", "more than once"},
		"duplicate addr":   {"a=127.0.0.1:1@127.0.0.1:2,b=127.0.0.1:1@127.0.0.1:3", "claimed by both"},
		"not host:port":    {"node1=localhost@127.0.0.1:51051", "not host:port"},
		"wildcard host":    {"node1=:50051@127.0.0.1:51051", "concrete host"},
		"zero host":        {"node1=0.0.0.0:50051@127.0.0.1:51051", "concrete host"},
		"wildcard on raft": {"node1=127.0.0.1:50051@:51051", "concrete host"},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := ParsePeers(tc.spec)
			if err == nil {
				t.Fatalf("ParsePeers(%q) succeeded, want an error", tc.spec)
			}
			if !strings.Contains(err.Error(), tc.wantSubstring) {
				t.Fatalf("error %q does not mention %q", err, tc.wantSubstring)
			}
		})
	}
}

// A bind address of ":51051" resolves to 0.0.0.0 and would be advertised to
// peers verbatim, telling each of them to connect to itself. Rejecting it at
// parse time turns a confusing runtime failure into a startup error.
func TestParsePeersRejectsWildcardBecauseItIsAdvertised(t *testing.T) {
	if _, err := ParsePeers("node1=127.0.0.1:50051@0.0.0.0:51051"); err == nil {
		t.Fatal("wildcard raft address accepted; peers would be told to dial themselves")
	}
}

func TestFindSelectsLocalNodeAndReportsUnknown(t *testing.T) {
	peers, err := ParsePeers(threeNodes)
	if err != nil {
		t.Fatalf("ParsePeers: %v", err)
	}

	self, err := Find(peers, "node2")
	if err != nil {
		t.Fatalf("Find: %v", err)
	}
	if self.RaftAddr != "127.0.0.1:51052" {
		t.Fatalf("Find returned the wrong peer: %+v", self)
	}

	_, err = Find(peers, "node9")
	if err == nil {
		t.Fatal("Find(node9) succeeded, want an error")
	}
	// The error should name the ids that do exist — this is the most common
	// startup typo.
	for _, want := range []string{"node1", "node2", "node3"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error %q does not list known id %q", err, want)
		}
	}
}

func TestGRPCAddrsMapsRaftIdentityToWorkerAddress(t *testing.T) {
	peers, err := ParsePeers(threeNodes)
	if err != nil {
		t.Fatalf("ParsePeers: %v", err)
	}

	addrs := GRPCAddrs(peers)
	if got := addrs[raft.ServerID("node3")]; got != "127.0.0.1:50053" {
		t.Fatalf("node3 gRPC addr = %q, want 127.0.0.1:50053", got)
	}
	// The Raft address must not leak into this map — redirecting a worker there
	// would send it to a port that speaks Raft, not gRPC.
	for id, addr := range addrs {
		for _, p := range peers {
			if p.ID == id && addr == p.RaftAddr {
				t.Fatalf("GRPCAddrs returned the raft address for %s", id)
			}
		}
	}
}

func TestServersRendersInitialConfiguration(t *testing.T) {
	peers, err := ParsePeers(threeNodes)
	if err != nil {
		t.Fatalf("ParsePeers: %v", err)
	}

	servers := Servers(peers)
	if len(servers) != 3 {
		t.Fatalf("got %d servers, want 3", len(servers))
	}
	for i, s := range servers {
		if s.Address != raft.ServerAddress(peers[i].RaftAddr) {
			t.Fatalf("server %d address = %q, want the raft address %q", i, s.Address, peers[i].RaftAddr)
		}
	}
}
