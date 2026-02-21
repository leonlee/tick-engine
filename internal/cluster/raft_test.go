package cluster

import (
	"io"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/raft"
)

// waitForLeader waits for the given node to become leader within timeout.
func waitForLeader(t *testing.T, n *Node, timeout time.Duration) {
	t.Helper()
	deadline := time.After(timeout)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-deadline:
			t.Fatalf("timeout waiting for node %s to become leader", n.config.ID)
		case <-ticker.C:
			if n.IsLeader() {
				return
			}
		}
	}
}

// waitForMembers waits until the FSM reports the expected member count.
func waitForMembers(t *testing.T, n *Node, expected int, timeout time.Duration) {
	t.Helper()
	deadline := time.After(timeout)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-deadline:
			t.Fatalf("timeout waiting for node %s to have %d members (has %d)",
				n.config.ID, expected, len(n.Members()))
		case <-ticker.C:
			if len(n.Members()) == expected {
				return
			}
		}
	}
}

// connectTransports connects two in-memory transports so they can communicate.
func connectTransports(t1, t2 raft.Transport) {
	inmem1 := t1.(*raft.InmemTransport)
	inmem2 := t2.(*raft.InmemTransport)
	inmem1.Connect(inmem2.LocalAddr(), inmem2)
	inmem2.Connect(inmem1.LocalAddr(), inmem1)
}

// newTestNode creates a new in-memory Raft node for testing.
func newTestNode(t *testing.T, id string, bootstrap bool, onChange func([]Member)) *Node {
	t.Helper()
	node, err := NewNode(NodeConfig{
		ID:        id,
		InMemory:  true,
		Bootstrap: bootstrap,
	}, onChange)
	if err != nil {
		t.Fatalf("create node %s: %v", id, err)
	}
	t.Cleanup(func() {
		if err := node.Shutdown(); err != nil {
			t.Errorf("shutdown node %s: %v", id, err)
		}
	})
	return node
}

func TestSingleNodeBootstrap(t *testing.T) {
	node := newTestNode(t, "node-1", true, nil)

	waitForLeader(t, node, 2*time.Second)

	if !node.IsLeader() {
		t.Error("single bootstrap node should be leader")
	}

	if addr := node.LeaderAddr(); addr == "" {
		t.Error("leader address should not be empty")
	}
}

func TestThreeNodeCluster(t *testing.T) {
	// Bootstrap the first node.
	node1 := newTestNode(t, "node-1", true, nil)
	waitForLeader(t, node1, 2*time.Second)

	// Create two follower nodes (not bootstrapped).
	node2 := newTestNode(t, "node-2", false, nil)
	node3 := newTestNode(t, "node-3", false, nil)

	// Connect all transports.
	connectTransports(node1.Transport(), node2.Transport())
	connectTransports(node1.Transport(), node3.Transport())
	connectTransports(node2.Transport(), node3.Transport())

	// Register node-1 in the FSM (bootstrap adds it to Raft config but not FSM).
	if err := node1.Join("node-1", "node-1"); err != nil {
		t.Fatalf("join node-1: %v", err)
	}
	// Join node2 and node3 via the leader.
	if err := node1.Join("node-2", "node-2"); err != nil {
		t.Fatalf("join node-2: %v", err)
	}
	if err := node1.Join("node-3", "node-3"); err != nil {
		t.Fatalf("join node-3: %v", err)
	}

	// Wait for all nodes to see 3 members via FSM.
	waitForMembers(t, node1, 3, 5*time.Second)
	waitForMembers(t, node2, 3, 5*time.Second)
	waitForMembers(t, node3, 3, 5*time.Second)

	// Verify the member IDs.
	members := node1.Members()
	ids := make(map[string]bool)
	for _, m := range members {
		ids[m.ID] = true
	}
	for _, expected := range []string{"node-1", "node-2", "node-3"} {
		if !ids[expected] {
			t.Errorf("expected member %s not found in %v", expected, members)
		}
	}
}

func TestNodeLeave(t *testing.T) {
	// Setup a 3-node cluster.
	node1 := newTestNode(t, "node-1", true, nil)
	waitForLeader(t, node1, 2*time.Second)

	node2 := newTestNode(t, "node-2", false, nil)
	node3 := newTestNode(t, "node-3", false, nil)

	connectTransports(node1.Transport(), node2.Transport())
	connectTransports(node1.Transport(), node3.Transport())
	connectTransports(node2.Transport(), node3.Transport())

	// Register node-1 in the FSM.
	if err := node1.Join("node-1", "node-1"); err != nil {
		t.Fatalf("join node-1: %v", err)
	}
	if err := node1.Join("node-2", "node-2"); err != nil {
		t.Fatalf("join node-2: %v", err)
	}
	if err := node1.Join("node-3", "node-3"); err != nil {
		t.Fatalf("join node-3: %v", err)
	}

	waitForMembers(t, node1, 3, 5*time.Second)

	// Remove node-3 from the cluster.
	if err := node1.Leave("node-3"); err != nil {
		t.Fatalf("leave node-3: %v", err)
	}

	// Wait for remaining nodes to see 2 members.
	waitForMembers(t, node1, 2, 5*time.Second)
	waitForMembers(t, node2, 2, 5*time.Second)

	// Verify node-3 is no longer in the member list.
	for _, m := range node1.Members() {
		if m.ID == "node-3" {
			t.Error("node-3 should not be in member list after leave")
		}
	}
}

func TestOnChangeCallback(t *testing.T) {
	var mu sync.Mutex
	var changes []MembershipChange

	onChange := func(members []Member) {
		mu.Lock()
		defer mu.Unlock()
		// Record the member count at each callback invocation.
		changes = append(changes, MembershipChange{Members: members})
	}

	// Bootstrap node-1 with onChange callback.
	node1 := newTestNode(t, "node-1", true, onChange)
	waitForLeader(t, node1, 2*time.Second)

	// Join node-1 itself (self-join to populate FSM).
	node2 := newTestNode(t, "node-2", false, nil)
	connectTransports(node1.Transport(), node2.Transport())

	if err := node1.Join("node-1", "node-1"); err != nil {
		t.Fatalf("join node-1: %v", err)
	}
	if err := node1.Join("node-2", "node-2"); err != nil {
		t.Fatalf("join node-2: %v", err)
	}

	waitForMembers(t, node1, 2, 5*time.Second)

	// Leave node-2.
	if err := node1.Leave("node-2"); err != nil {
		t.Fatalf("leave node-2: %v", err)
	}

	waitForMembers(t, node1, 1, 5*time.Second)

	// Verify onChange was called for each change.
	mu.Lock()
	defer mu.Unlock()
	if len(changes) < 3 {
		t.Errorf("expected at least 3 onChange calls (join-1, join-2, leave-2), got %d", len(changes))
	}
}

func TestFSMSnapshotRestore(t *testing.T) {
	// Create an FSM and add some members.
	fsm := NewMembershipFSM(nil)

	fsm.mu.Lock()
	fsm.members["node-1"] = Member{ID: "node-1", Address: "addr-1"}
	fsm.members["node-2"] = Member{ID: "node-2", Address: "addr-2"}
	fsm.mu.Unlock()

	// Take a snapshot.
	snap, err := fsm.Snapshot()
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}

	// Write snapshot to a buffer.
	sink := &testSnapshotSink{}
	if err := snap.Persist(sink); err != nil {
		t.Fatalf("persist: %v", err)
	}

	// Create a new FSM and restore from snapshot.
	fsm2 := NewMembershipFSM(nil)
	reader := &testSnapshotReader{data: sink.data}
	if err := fsm2.Restore(reader); err != nil {
		t.Fatalf("restore: %v", err)
	}

	// Verify restored members.
	members := fsm2.Members()
	if len(members) != 2 {
		t.Fatalf("expected 2 members after restore, got %d", len(members))
	}

	ids := make(map[string]bool)
	for _, m := range members {
		ids[m.ID] = true
	}
	if !ids["node-1"] || !ids["node-2"] {
		t.Errorf("expected node-1 and node-2, got %v", members)
	}
}

// testSnapshotSink implements raft.SnapshotSink for testing.
type testSnapshotSink struct {
	data []byte
}

func (s *testSnapshotSink) Write(p []byte) (n int, err error) {
	s.data = append(s.data, p...)
	return len(p), nil
}

func (s *testSnapshotSink) Close() error { return nil }

func (s *testSnapshotSink) ID() string { return "test" }

func (s *testSnapshotSink) Cancel() error { return nil }

// testSnapshotReader implements io.ReadCloser for testing snapshot restore.
type testSnapshotReader struct {
	data   []byte
	offset int
}

func (r *testSnapshotReader) Read(p []byte) (n int, err error) {
	if r.offset >= len(r.data) {
		return 0, io.EOF
	}
	n = copy(p, r.data[r.offset:])
	r.offset += n
	if r.offset >= len(r.data) {
		return n, io.EOF
	}
	return n, nil
}

func (r *testSnapshotReader) Close() error { return nil }
