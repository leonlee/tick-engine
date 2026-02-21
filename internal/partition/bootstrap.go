package partition

import (
	"fmt"

	"github.com/tickengine/tick-engine/internal/cluster"
)

// BootstrapConfig holds the configuration for wiring cluster and partition subsystems.
type BootstrapConfig struct {
	NodeConfig     cluster.NodeConfig
	PartitionCount int // 256 per CONTEXT.md
}

// BootstrapResult holds the initialized subsystem components.
type BootstrapResult struct {
	Node *cluster.Node
	Ring *Ring
}

// Bootstrap creates and wires the cluster node, consistent hashing ring, and
// the critical connection between them. The Raft FSM's onChange callback is set
// to an adapter function that extracts node IDs from []cluster.Member and calls
// ring.UpdateMembers, ensuring that every Raft membership change (join/leave)
// automatically propagates to the consistent hashing ring.
//
// Creation order matters: Ring is created first so it exists when the Raft FSM
// fires its first onChange callback (which can happen during bootstrap).
func Bootstrap(cfg BootstrapConfig) (*BootstrapResult, error) {
	if cfg.PartitionCount <= 0 {
		return nil, fmt.Errorf("bootstrap: partition count must be > 0, got %d", cfg.PartitionCount)
	}

	// 1. Create the consistent hashing ring.
	ring := NewRing(cfg.PartitionCount)

	// 2. Create the adapter: cluster.Node's onChange is func([]cluster.Member),
	//    but Ring.UpdateMembers expects []string (node IDs).
	//    The adapter extracts Member.ID from each member.
	onChange := func(members []cluster.Member) {
		nodeIDs := make([]string, len(members))
		for i, m := range members {
			nodeIDs[i] = m.ID
		}
		ring.UpdateMembers(nodeIDs)
	}

	// 3. Create the Raft node with the onChange callback wired to the ring.
	node, err := cluster.NewNode(cfg.NodeConfig, onChange)
	if err != nil {
		return nil, fmt.Errorf("bootstrap cluster node: %w", err)
	}

	return &BootstrapResult{
		Node: node,
		Ring: ring,
	}, nil
}
