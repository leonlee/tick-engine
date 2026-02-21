package partition

import (
	"fmt"
	"sync"
	"testing"
)

const testPartitionCount = 256

func TestSingleNodeGetsAllPartitions(t *testing.T) {
	ring := NewRing(testPartitionCount)
	ring.UpdateMembers([]string{"node-1"})

	partitions := ring.PartitionsForNode("node-1")
	if len(partitions) != testPartitionCount {
		t.Errorf("single node should own all %d partitions, got %d", testPartitionCount, len(partitions))
	}
}

func TestTwoNodesSplitPartitions(t *testing.T) {
	ring := NewRing(testPartitionCount)
	ring.UpdateMembers([]string{"node-1", "node-2"})

	p1 := ring.PartitionsForNode("node-1")
	p2 := ring.PartitionsForNode("node-2")

	if len(p1) == 0 {
		t.Error("node-1 should own at least 1 partition")
	}
	if len(p2) == 0 {
		t.Error("node-2 should own at least 1 partition")
	}
	if len(p1)+len(p2) != testPartitionCount {
		t.Errorf("total partitions should be %d, got %d+%d=%d",
			testPartitionCount, len(p1), len(p2), len(p1)+len(p2))
	}
}

func TestThreeNodesDistributePartitions(t *testing.T) {
	ring := NewRing(testPartitionCount)
	ring.UpdateMembers([]string{"node-1", "node-2", "node-3"})

	total := 0
	assigned := make(map[int]string)

	for _, nodeID := range []string{"node-1", "node-2", "node-3"} {
		partitions := ring.PartitionsForNode(nodeID)
		if len(partitions) == 0 {
			t.Errorf("%s should own at least 1 partition", nodeID)
		}
		for _, p := range partitions {
			if existing, ok := assigned[p]; ok {
				t.Errorf("partition %d assigned to both %s and %s", p, existing, nodeID)
			}
			assigned[p] = nodeID
		}
		total += len(partitions)
	}

	if total != testPartitionCount {
		t.Errorf("total partitions should be %d, got %d", testPartitionCount, total)
	}
}

func TestAddingNodeMinimalReassignment(t *testing.T) {
	ring := NewRing(testPartitionCount)

	// Start with 2 nodes.
	ring.UpdateMembers([]string{"node-1", "node-2"})
	before := make(map[int]string, testPartitionCount)
	for i := 0; i < testPartitionCount; i++ {
		node, _ := ring.NodeForPartition(i)
		before[i] = node
	}

	// Add a third node.
	ring.UpdateMembers([]string{"node-1", "node-2", "node-3"})
	changed := 0
	for i := 0; i < testPartitionCount; i++ {
		node, _ := ring.NodeForPartition(i)
		if node != before[i] {
			changed++
		}
	}

	// Consistent hashing property: not all partitions should change.
	if changed == 0 {
		t.Error("adding a node should change at least some partition assignments")
	}
	if changed == testPartitionCount {
		t.Error("adding a node should NOT change all partition assignments (consistent hashing property)")
	}

	// The new node should own some partitions.
	p3 := ring.PartitionsForNode("node-3")
	if len(p3) == 0 {
		t.Error("new node-3 should own at least 1 partition after being added")
	}
}

func TestRemovingNodeReassignsOnlyThatNodesPartitions(t *testing.T) {
	ring := NewRing(testPartitionCount)

	// Start with 3 nodes.
	ring.UpdateMembers([]string{"node-1", "node-2", "node-3"})
	beforeOwnership := make(map[int]string, testPartitionCount)
	for i := 0; i < testPartitionCount; i++ {
		node, _ := ring.NodeForPartition(i)
		beforeOwnership[i] = node
	}

	// Remove node-3.
	ring.UpdateMembers([]string{"node-1", "node-2"})

	for i := 0; i < testPartitionCount; i++ {
		afterNode, _ := ring.NodeForPartition(i)
		beforeNode := beforeOwnership[i]
		if beforeNode != "node-3" && afterNode != beforeNode {
			t.Errorf("partition %d was owned by %s (not node-3) but changed to %s after removing node-3",
				i, beforeNode, afterNode)
		}
	}
}

func TestEmptyRingReturnsEmpty(t *testing.T) {
	ring := NewRing(testPartitionCount)

	partitions := ring.PartitionsForNode("node-1")
	if len(partitions) != 0 {
		t.Errorf("empty ring should return 0 partitions, got %d", len(partitions))
	}

	_, ok := ring.NodeForPartition(0)
	if ok {
		t.Error("empty ring should return false for NodeForPartition")
	}
}

func TestNodeForPartitionReturnsCorrectNode(t *testing.T) {
	ring := NewRing(testPartitionCount)
	ring.UpdateMembers([]string{"node-1", "node-2", "node-3"})

	// For each partition, the node returned by NodeForPartition should
	// have that partition in its PartitionsForNode list.
	for i := 0; i < testPartitionCount; i++ {
		node, ok := ring.NodeForPartition(i)
		if !ok {
			t.Errorf("partition %d has no owner", i)
			continue
		}

		partitions := ring.PartitionsForNode(node)
		found := false
		for _, p := range partitions {
			if p == i {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("partition %d maps to %s via NodeForPartition, but not found in PartitionsForNode(%s)",
				i, node, node)
		}
	}
}

func TestConcurrentAccess(t *testing.T) {
	ring := NewRing(testPartitionCount)
	ring.UpdateMembers([]string{"node-1", "node-2"})

	var wg sync.WaitGroup
	const goroutines = 10

	// Half the goroutines do reads, half do writes.
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			if id%2 == 0 {
				// Reader: query partitions.
				for j := 0; j < 100; j++ {
					ring.PartitionsForNode(fmt.Sprintf("node-%d", (j%3)+1))
					ring.NodeForPartition(j % testPartitionCount)
				}
			} else {
				// Writer: update members.
				for j := 0; j < 50; j++ {
					members := []string{"node-1", "node-2"}
					if j%2 == 0 {
						members = append(members, "node-3")
					}
					ring.UpdateMembers(members)
				}
			}
		}(i)
	}

	wg.Wait()
	// If we reach here without data race, the test passes.
	// Run with -race flag to detect races.
}
