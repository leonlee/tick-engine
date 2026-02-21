package partition

import (
	"testing"
	"time"

	"github.com/hashicorp/raft"

	"github.com/tickengine/tick-engine/internal/cluster"
)

const bootstrapPartitionCount = 256

// waitForLeader waits for the given node to become leader within timeout.
func waitForLeader(t *testing.T, n *cluster.Node, timeout time.Duration) {
	t.Helper()
	deadline := time.After(timeout)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-deadline:
			t.Fatalf("timeout waiting for leader")
		case <-ticker.C:
			if n.IsLeader() {
				return
			}
		}
	}
}

// waitForMembers waits until the node reports the expected member count.
func waitForMembers(t *testing.T, n *cluster.Node, expected int, timeout time.Duration) {
	t.Helper()
	deadline := time.After(timeout)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-deadline:
			t.Fatalf("timeout waiting for %d members (have %d)", expected, len(n.Members()))
		case <-ticker.C:
			if len(n.Members()) == expected {
				return
			}
		}
	}
}

// waitForPartitions waits until the ring assigns > 0 partitions to the node.
func waitForPartitions(t *testing.T, ring *Ring, nodeID string, timeout time.Duration) {
	t.Helper()
	deadline := time.After(timeout)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-deadline:
			t.Fatalf("timeout waiting for partitions for %s", nodeID)
		case <-ticker.C:
			if len(ring.PartitionsForNode(nodeID)) > 0 {
				return
			}
		}
	}
}

// connectTransports connects two in-memory Raft transports.
func connectTransports(t1, t2 raft.Transport) {
	inmem1 := t1.(*raft.InmemTransport)
	inmem2 := t2.(*raft.InmemTransport)
	inmem1.Connect(inmem2.LocalAddr(), inmem2)
	inmem2.Connect(inmem1.LocalAddr(), inmem1)
}

func TestBootstrapSingleNode(t *testing.T) {
	result, err := Bootstrap(BootstrapConfig{
		NodeConfig: cluster.NodeConfig{
			ID:        "node-1",
			InMemory:  true,
			Bootstrap: true,
		},
		PartitionCount: bootstrapPartitionCount,
	})
	if err != nil {
		t.Fatalf("Bootstrap() error: %v", err)
	}
	t.Cleanup(func() {
		_ = result.Node.Shutdown()
	})

	waitForLeader(t, result.Node, 2*time.Second)

	// Register node-1 in the FSM (bootstrap adds to Raft config but not FSM).
	if err := result.Node.Join("node-1", "node-1"); err != nil {
		t.Fatalf("join node-1: %v", err)
	}

	waitForMembers(t, result.Node, 1, 2*time.Second)

	// After the FSM onChange fires, ring should have all 256 partitions for node-1.
	waitForPartitions(t, result.Ring, "node-1", 2*time.Second)

	partitions := result.Ring.PartitionsForNode("node-1")
	if len(partitions) != bootstrapPartitionCount {
		t.Errorf("single node should own all %d partitions, got %d",
			bootstrapPartitionCount, len(partitions))
	}
}

func TestBootstrapRaftJoinPropagatestoRing(t *testing.T) {
	// 1. Bootstrap node-1.
	result1, err := Bootstrap(BootstrapConfig{
		NodeConfig: cluster.NodeConfig{
			ID:        "node-1",
			InMemory:  true,
			Bootstrap: true,
		},
		PartitionCount: bootstrapPartitionCount,
	})
	if err != nil {
		t.Fatalf("Bootstrap node-1 error: %v", err)
	}
	t.Cleanup(func() {
		_ = result1.Node.Shutdown()
	})

	waitForLeader(t, result1.Node, 2*time.Second)

	// Self-register node-1 in FSM.
	if err := result1.Node.Join("node-1", "node-1"); err != nil {
		t.Fatalf("join node-1: %v", err)
	}
	waitForMembers(t, result1.Node, 1, 2*time.Second)

	// Verify node-1 has all 256 partitions.
	waitForPartitions(t, result1.Ring, "node-1", 2*time.Second)
	before := len(result1.Ring.PartitionsForNode("node-1"))
	if before != bootstrapPartitionCount {
		t.Fatalf("node-1 initial partitions = %d, want %d", before, bootstrapPartitionCount)
	}

	// 2. Create node-2 using Bootstrap (also wired to its own ring).
	result2, err := Bootstrap(BootstrapConfig{
		NodeConfig: cluster.NodeConfig{
			ID:       "node-2",
			InMemory: true,
		},
		PartitionCount: bootstrapPartitionCount,
	})
	if err != nil {
		t.Fatalf("Bootstrap node-2 error: %v", err)
	}
	t.Cleanup(func() {
		_ = result2.Node.Shutdown()
	})

	// Connect transports.
	connectTransports(result1.Node.Transport(), result2.Node.Transport())

	// Join node-2 to the cluster via the leader.
	if err := result1.Node.Join("node-2", "node-2"); err != nil {
		t.Fatalf("join node-2: %v", err)
	}

	// Wait for membership propagation.
	waitForMembers(t, result1.Node, 2, 5*time.Second)

	// 3. Verify: node-1's ring should now have FEWER than 256 partitions.
	// The onChange callback from FSM should have triggered ring.UpdateMembers.
	waitForPartitions(t, result1.Ring, "node-2", 5*time.Second)

	p1 := result1.Ring.PartitionsForNode("node-1")
	p2 := result1.Ring.PartitionsForNode("node-2")

	if len(p1) >= bootstrapPartitionCount {
		t.Errorf("after join: node-1 has %d partitions, want < %d", len(p1), bootstrapPartitionCount)
	}
	if len(p2) == 0 {
		t.Error("after join: node-2 has 0 partitions, want > 0")
	}
	if len(p1)+len(p2) != bootstrapPartitionCount {
		t.Errorf("total partitions = %d + %d = %d, want %d",
			len(p1), len(p2), len(p1)+len(p2), bootstrapPartitionCount)
	}
}

func TestBootstrapRaftLeavePropagatestoRing(t *testing.T) {
	// Setup a 2-node cluster.
	result1, err := Bootstrap(BootstrapConfig{
		NodeConfig: cluster.NodeConfig{
			ID:        "node-1",
			InMemory:  true,
			Bootstrap: true,
		},
		PartitionCount: bootstrapPartitionCount,
	})
	if err != nil {
		t.Fatalf("Bootstrap node-1 error: %v", err)
	}
	t.Cleanup(func() {
		_ = result1.Node.Shutdown()
	})

	waitForLeader(t, result1.Node, 2*time.Second)

	// Self-register and join node-2.
	if err := result1.Node.Join("node-1", "node-1"); err != nil {
		t.Fatalf("join node-1: %v", err)
	}

	result2, err := Bootstrap(BootstrapConfig{
		NodeConfig: cluster.NodeConfig{
			ID:       "node-2",
			InMemory: true,
		},
		PartitionCount: bootstrapPartitionCount,
	})
	if err != nil {
		t.Fatalf("Bootstrap node-2 error: %v", err)
	}
	t.Cleanup(func() {
		_ = result2.Node.Shutdown()
	})

	connectTransports(result1.Node.Transport(), result2.Node.Transport())

	if err := result1.Node.Join("node-2", "node-2"); err != nil {
		t.Fatalf("join node-2: %v", err)
	}

	waitForMembers(t, result1.Node, 2, 5*time.Second)
	waitForPartitions(t, result1.Ring, "node-2", 5*time.Second)

	// Verify 2-node split.
	p1Before := len(result1.Ring.PartitionsForNode("node-1"))
	p2Before := len(result1.Ring.PartitionsForNode("node-2"))
	if p1Before+p2Before != bootstrapPartitionCount {
		t.Fatalf("before leave: total = %d, want %d", p1Before+p2Before, bootstrapPartitionCount)
	}

	// Remove node-2.
	if err := result1.Node.Leave("node-2"); err != nil {
		t.Fatalf("leave node-2: %v", err)
	}

	waitForMembers(t, result1.Node, 1, 5*time.Second)

	// Wait for ring to reflect the change. After node-2 leaves, node-1 should
	// get all 256 partitions back.
	deadline := time.After(5 * time.Second)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		p1After := result1.Ring.PartitionsForNode("node-1")
		if len(p1After) == bootstrapPartitionCount {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("timeout waiting for node-1 to reclaim all partitions after leave (has %d)",
				len(result1.Ring.PartitionsForNode("node-1")))
		case <-ticker.C:
		}
	}

	p1After := result1.Ring.PartitionsForNode("node-1")
	if len(p1After) != bootstrapPartitionCount {
		t.Errorf("after leave: node-1 has %d partitions, want %d", len(p1After), bootstrapPartitionCount)
	}

	p2After := result1.Ring.PartitionsForNode("node-2")
	if len(p2After) != 0 {
		t.Errorf("after leave: node-2 has %d partitions, want 0", len(p2After))
	}
}

func TestBootstrapInvalidConfig(t *testing.T) {
	// Empty node ID should cause an error from Raft.
	_, err := Bootstrap(BootstrapConfig{
		NodeConfig: cluster.NodeConfig{
			ID:        "",
			InMemory:  true,
			Bootstrap: true,
		},
		PartitionCount: bootstrapPartitionCount,
	})
	if err == nil {
		t.Error("Bootstrap with empty node ID should return error")
	}
}

func TestBootstrapInvalidPartitionCount(t *testing.T) {
	_, err := Bootstrap(BootstrapConfig{
		NodeConfig: cluster.NodeConfig{
			ID:        "node-1",
			InMemory:  true,
			Bootstrap: true,
		},
		PartitionCount: 0,
	})
	if err == nil {
		t.Error("Bootstrap with partition count 0 should return error")
	}
}
