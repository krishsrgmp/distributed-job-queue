// Package cluster turns a static peer list into a running Raft node.
//
// The whole topology comes from one --peers string, identical on every node,
// with --node-id selecting which entry describes the local process. Deriving
// the local addresses from that entry rather than from separate flags means
// there is no way for a node's own idea of its address to disagree with what
// its peers were told about it.
package cluster

import (
	"fmt"
	"net"
	"strings"

	"github.com/hashicorp/raft"
)

// Peer is one coordinator: its Raft identity, the address workers dial, and the
// address its peers dial.
type Peer struct {
	ID       raft.ServerID
	GRPCAddr string
	RaftAddr string
}

// ParsePeers reads the cluster topology from a spec of the form
//
//	node1=127.0.0.1:50051@127.0.0.1:51051,node2=127.0.0.1:50052@127.0.0.1:51052
//
// where each entry is id=grpcAddr@raftAddr. Order is preserved so that a
// bootstrapping node builds the same raft.Configuration every time.
func ParsePeers(spec string) ([]Peer, error) {
	spec = strings.TrimSpace(spec)
	if spec == "" {
		return nil, fmt.Errorf("cluster: peer list is empty")
	}

	var (
		peers    []Peer
		seenID   = map[string]bool{}
		seenAddr = map[string]string{}
		entries  = strings.Split(spec, ",")
	)
	for _, entry := range entries {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}

		id, addrs, ok := strings.Cut(entry, "=")
		if !ok {
			return nil, fmt.Errorf("cluster: peer %q: want id=grpcAddr@raftAddr", entry)
		}
		grpcAddr, raftAddr, ok := strings.Cut(addrs, "@")
		if !ok {
			return nil, fmt.Errorf("cluster: peer %q: want id=grpcAddr@raftAddr", entry)
		}

		id = strings.TrimSpace(id)
		grpcAddr = strings.TrimSpace(grpcAddr)
		raftAddr = strings.TrimSpace(raftAddr)

		if id == "" {
			return nil, fmt.Errorf("cluster: peer %q: empty id", entry)
		}
		if seenID[id] {
			return nil, fmt.Errorf("cluster: peer id %q appears more than once", id)
		}
		seenID[id] = true

		for label, addr := range map[string]string{"grpc": grpcAddr, "raft": raftAddr} {
			if err := validAddr(addr); err != nil {
				return nil, fmt.Errorf("cluster: peer %q: %s address: %w", id, label, err)
			}
			if prev, dup := seenAddr[addr]; dup {
				return nil, fmt.Errorf("cluster: address %s is claimed by both %q and %q", addr, prev, id)
			}
			seenAddr[addr] = id
		}

		peers = append(peers, Peer{ID: raft.ServerID(id), GRPCAddr: grpcAddr, RaftAddr: raftAddr})
	}

	if len(peers) == 0 {
		return nil, fmt.Errorf("cluster: peer list is empty")
	}
	return peers, nil
}

// validAddr rejects the wildcard forms that look fine in a flag but break Raft.
// A node's Raft address is advertised to its peers verbatim, so ":51051" or
// "0.0.0.0:51051" would tell the others to connect to themselves.
func validAddr(addr string) error {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("%q is not host:port: %w", addr, err)
	}
	if port == "" {
		return fmt.Errorf("%q has no port", addr)
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		return fmt.Errorf("%q must name a concrete host (peers dial this address verbatim)", addr)
	}
	return nil
}

// Find returns the peer entry describing the local node.
func Find(peers []Peer, id string) (Peer, error) {
	for _, p := range peers {
		if string(p.ID) == id {
			return p, nil
		}
	}
	known := make([]string, 0, len(peers))
	for _, p := range peers {
		known = append(known, string(p.ID))
	}
	return Peer{}, fmt.Errorf("cluster: node id %q is not in the peer list (known: %s)", id, strings.Join(known, ", "))
}

// GRPCAddrs maps Raft identities to the addresses workers should dial.
//
// This mapping is why the peer list carries both addresses: raft.LeaderWithID
// reports the leader's *Raft* address, which is not something a worker can use.
// Redirecting a worker requires translating that back to a gRPC address.
func GRPCAddrs(peers []Peer) map[raft.ServerID]string {
	m := make(map[raft.ServerID]string, len(peers))
	for _, p := range peers {
		m[p.ID] = p.GRPCAddr
	}
	return m
}

// Servers renders the peer list as an initial Raft configuration.
func Servers(peers []Peer) []raft.Server {
	servers := make([]raft.Server, 0, len(peers))
	for _, p := range peers {
		servers = append(servers, raft.Server{
			ID:      p.ID,
			Address: raft.ServerAddress(p.RaftAddr),
		})
	}
	return servers
}
