package cluster

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
)

// NodeConfig configures a Raft cluster node.
type NodeConfig struct {
	ID        string // Unique node identifier. Required.
	BindAddr  string // Raft transport address. Required for production.
	DataDir   string // Directory for Raft persistent state. Required for production.
	Bootstrap bool   // If true, bootstrap a new cluster with this node as the sole voter.
	JoinAddr  string // Address of an existing node to join. Empty = bootstrap mode.
	InMemory  bool   // If true, use in-memory stores and transport (for testing).
}

// Node wraps a hashicorp/raft instance with membership tracking.
// It manages the Raft lifecycle (create, bootstrap, join, shutdown)
// and exposes membership operations that are applied through Raft consensus.
type Node struct {
	raft      *raft.Raft
	fsm       *MembershipFSM
	transport raft.Transport
	logStore  raft.LogStore
	stable    raft.StableStore
	snaps     raft.SnapshotStore

	config NodeConfig
}

// NewNode creates a new Raft cluster node. The onChange callback is invoked
// whenever cluster membership changes (join/leave), providing the full member
// list for downstream partition recalculation.
//
// If cfg.InMemory is true, all stores use in-memory implementations suitable
// for testing. Otherwise, BoltDB and file-based stores are used for production.
//
// If cfg.Bootstrap is true and no existing Raft state is found, the node
// bootstraps a new single-node cluster with itself as the sole voter.
func NewNode(cfg NodeConfig, onChange func([]Member)) (*Node, error) {
	fsm := NewMembershipFSM(onChange)

	raftConfig := raft.DefaultConfig()
	raftConfig.LocalID = raft.ServerID(cfg.ID)

	var (
		logStore  raft.LogStore
		stable    raft.StableStore
		snaps     raft.SnapshotStore
		transport raft.Transport
	)

	if cfg.InMemory {
		// Testing configuration: in-memory stores with aggressive timeouts.
		store := raft.NewInmemStore()
		logStore = store
		stable = store
		snaps = raft.NewInmemSnapshotStore()

		_, inmemTransport := raft.NewInmemTransportWithTimeout(raft.ServerAddress(cfg.ID), time.Second)
		transport = inmemTransport

		// Aggressive timeouts for fast tests.
		raftConfig.HeartbeatTimeout = 50 * time.Millisecond
		raftConfig.ElectionTimeout = 50 * time.Millisecond
		raftConfig.LeaderLeaseTimeout = 50 * time.Millisecond
		raftConfig.CommitTimeout = 5 * time.Millisecond

	} else {
		// Production configuration: persistent stores with TCP transport.
		if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
			return nil, fmt.Errorf("create raft data dir: %w", err)
		}

		boltStore, err := raftboltdb.NewBoltStore(filepath.Join(cfg.DataDir, "raft.db"))
		if err != nil {
			return nil, fmt.Errorf("create bolt store: %w", err)
		}
		logStore = boltStore
		stable = boltStore

		fileSnaps, err := raft.NewFileSnapshotStore(cfg.DataDir, 2, os.Stderr)
		if err != nil {
			return nil, fmt.Errorf("create snapshot store: %w", err)
		}
		snaps = fileSnaps

		tcpTransport, err := raft.NewTCPTransport(cfg.BindAddr, nil, 3, 10*time.Second, os.Stderr)
		if err != nil {
			return nil, fmt.Errorf("create tcp transport: %w", err)
		}
		transport = tcpTransport
	}

	// Suppress default Raft logging in tests.
	if cfg.InMemory {
		raftConfig.LogOutput = io.Discard
	}

	r, err := raft.NewRaft(raftConfig, fsm, logStore, stable, snaps, transport)
	if err != nil {
		return nil, fmt.Errorf("create raft instance: %w", err)
	}

	// Bootstrap the cluster if requested and no existing state found.
	// Per RESEARCH.md Pitfall 4: BootstrapCluster must be called exactly once.
	if cfg.Bootstrap {
		hasState, err := raft.HasExistingState(logStore, stable, snaps)
		if err != nil {
			return nil, fmt.Errorf("check existing state: %w", err)
		}
		if !hasState {
			configuration := raft.Configuration{
				Servers: []raft.Server{
					{
						ID:      raft.ServerID(cfg.ID),
						Address: transport.LocalAddr(),
					},
				},
			}
			if err := r.BootstrapCluster(configuration).Error(); err != nil {
				return nil, fmt.Errorf("bootstrap cluster: %w", err)
			}
		}
	}

	return &Node{
		raft:      r,
		fsm:       fsm,
		transport: transport,
		logStore:  logStore,
		stable:    stable,
		snaps:     snaps,
		config:    cfg,
	}, nil
}

// Join adds a node to the cluster. This is a leader-only operation. It adds
// the node as a Raft voter and applies a join command through the FSM to
// notify all nodes of the membership change.
func (n *Node) Join(nodeID, addr string) error {
	if n.raft.State() != raft.Leader {
		return fmt.Errorf("not the leader; leader is at %s", n.raft.Leader())
	}

	// Add the node as a voter in Raft.
	future := n.raft.AddVoter(raft.ServerID(nodeID), raft.ServerAddress(addr), 0, 5*time.Second)
	if err := future.Error(); err != nil {
		return fmt.Errorf("add voter %s: %w", nodeID, err)
	}

	// Apply a join command through the FSM so all nodes update their member list.
	cmd, err := json.Marshal(fsmCommand{
		Action: "join",
		Member: Member{ID: nodeID, Address: addr},
	})
	if err != nil {
		return fmt.Errorf("marshal join command: %w", err)
	}

	applyFuture := n.raft.Apply(cmd, 5*time.Second)
	if err := applyFuture.Error(); err != nil {
		return fmt.Errorf("apply join command for %s: %w", nodeID, err)
	}

	return nil
}

// Leave removes a node from the cluster. This is a leader-only operation. It
// applies a leave command through the FSM and then removes the server from
// the Raft configuration.
func (n *Node) Leave(nodeID string) error {
	if n.raft.State() != raft.Leader {
		return fmt.Errorf("not the leader; leader is at %s", n.raft.Leader())
	}

	// Apply a leave command through the FSM so all nodes update their member list.
	cmd, err := json.Marshal(fsmCommand{
		Action: "leave",
		Member: Member{ID: nodeID},
	})
	if err != nil {
		return fmt.Errorf("marshal leave command: %w", err)
	}

	applyFuture := n.raft.Apply(cmd, 5*time.Second)
	if err := applyFuture.Error(); err != nil {
		return fmt.Errorf("apply leave command for %s: %w", nodeID, err)
	}

	// Remove the server from the Raft configuration.
	removeFuture := n.raft.RemoveServer(raft.ServerID(nodeID), 0, 5*time.Second)
	if err := removeFuture.Error(); err != nil {
		return fmt.Errorf("remove server %s: %w", nodeID, err)
	}

	return nil
}

// Shutdown gracefully shuts down the Raft node.
func (n *Node) Shutdown() error {
	future := n.raft.Shutdown()
	if err := future.Error(); err != nil {
		return fmt.Errorf("raft shutdown: %w", err)
	}
	return nil
}

// IsLeader returns true if this node is the current Raft leader.
func (n *Node) IsLeader() bool {
	return n.raft.State() == raft.Leader
}

// LeaderAddr returns the address of the current Raft leader.
// Returns an empty string if no leader is known.
func (n *Node) LeaderAddr() string {
	addr, _ := n.raft.LeaderWithID()
	return string(addr)
}

// Members returns the current cluster member list from the FSM.
func (n *Node) Members() []Member {
	return n.fsm.Members()
}

// Transport returns the underlying Raft transport. This is primarily used
// in tests to connect in-memory transports between nodes.
func (n *Node) Transport() raft.Transport {
	return n.transport
}

// Raft returns the underlying hashicorp/raft instance. This is exposed for
// advanced use cases such as Raft configuration queries.
func (n *Node) Raft() *raft.Raft {
	return n.raft
}
