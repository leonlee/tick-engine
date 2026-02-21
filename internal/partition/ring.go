package partition

import (
	"fmt"
	"sync"

	"github.com/serialx/hashring"
)

// Ring wraps a consistent hashing ring for partition-to-node mapping.
// It maps a fixed number of partitions to cluster nodes using consistent
// hashing, ensuring minimal partition reassignment when nodes join or leave.
//
// Thread-safe: the ring is rebuilt atomically on membership changes via
// UpdateMembers, which is called by the Raft FSM onChange callback.
type Ring struct {
	mu             sync.RWMutex
	ring           *hashring.HashRing
	partitionCount int
}

// NewRing creates a new consistent hashing ring with the given partition count.
// The ring starts empty (no members); call UpdateMembers to populate it.
func NewRing(partitionCount int) *Ring {
	return &Ring{
		ring:           hashring.New(nil),
		partitionCount: partitionCount,
	}
}

// UpdateMembers rebuilds the ring with the given node IDs.
// This is the integration point with the Raft FSM onChange callback:
// when cluster membership changes, the FSM calls this method with the
// updated list of node IDs to recalculate partition-to-node mapping.
func (r *Ring) UpdateMembers(nodeIDs []string) {
	newRing := hashring.New(nodeIDs)
	r.mu.Lock()
	r.ring = newRing
	r.mu.Unlock()
}

// PartitionsForNode returns which partition IDs should be owned by nodeID.
// It iterates all partitions and returns those that hash to this node.
// Returns an empty slice if the ring has no members or nodeID is not in the ring.
func (r *Ring) PartitionsForNode(nodeID string) []int {
	r.mu.RLock()
	ring := r.ring
	r.mu.RUnlock()

	var owned []int
	for i := 0; i < r.partitionCount; i++ {
		node, ok := ring.GetNode(partitionKey(i))
		if ok && node == nodeID {
			owned = append(owned, i)
		}
	}
	return owned
}

// NodeForPartition returns which node should own the given partition.
// Returns the node ID and true if a node is found, or empty string and
// false if the ring has no members.
func (r *Ring) NodeForPartition(partitionID int) (string, bool) {
	r.mu.RLock()
	ring := r.ring
	r.mu.RUnlock()

	return ring.GetNode(partitionKey(partitionID))
}

// partitionKey returns the consistent hashing key for a partition.
func partitionKey(partitionID int) string {
	return fmt.Sprintf("partition-%d", partitionID)
}
