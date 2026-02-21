package partition

import (
	"encoding/json"
	"net/http"
	"time"
)

// DebugLeaseInfo represents a single partition's lease state for the debug endpoint.
type DebugLeaseInfo struct {
	PartitionID  int    `json:"partition_id"`
	FencingToken int64  `json:"fencing_token"`
	TTLRemaining string `json:"ttl_remaining"` // Human-readable duration
	State        string `json:"state"`         // "owned" or "target" (in ring but not yet acquired)
}

// DebugResponse is the JSON response from /debug/leases.
type DebugResponse struct {
	NodeID         string           `json:"node_id"`
	OwnedCount     int              `json:"owned_count"`
	TargetCount    int              `json:"target_count"`
	Partitions     []DebugLeaseInfo `json:"partitions"`
	ClusterMembers int              `json:"cluster_members"`
}

// MemberCounter provides the count of cluster members for the debug endpoint.
type MemberCounter interface {
	MemberCount() int
}

// DebugHandler returns an http.HandlerFunc that exposes lease state as JSON.
// The handler reads owned partitions from the Manager and target partitions
// from the Ring. Per CONTEXT.md: "Expose local debug endpoint showing owned
// partitions, TTL remaining, fencing tokens."
func DebugHandler(manager *Manager, ring PartitionRing, members MemberCounter) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		now := time.Now()

		// Get owned partitions from manager.
		owned := manager.OwnedPartitions()
		ownedSet := make(map[int]OwnedPartition, len(owned))
		for _, o := range owned {
			ownedSet[o.PartitionID] = o
		}

		// Get target partitions from ring.
		targets := ring.PartitionsForNode(manager.nodeID)

		// Build partition info list. Include both owned and target-but-not-yet-acquired.
		var partitions []DebugLeaseInfo
		seen := make(map[int]bool)

		// First: all owned partitions.
		for _, o := range owned {
			remaining := o.ExpiresAt.Sub(now)
			ttlStr := "expired"
			if remaining > 0 {
				ttlStr = remaining.Truncate(time.Second).String()
			}
			partitions = append(partitions, DebugLeaseInfo{
				PartitionID:  o.PartitionID,
				FencingToken: o.FencingToken,
				TTLRemaining: ttlStr,
				State:        "owned",
			})
			seen[o.PartitionID] = true
		}

		// Second: target partitions not yet acquired.
		for _, pid := range targets {
			if seen[pid] {
				continue
			}
			partitions = append(partitions, DebugLeaseInfo{
				PartitionID:  pid,
				FencingToken: 0,
				TTLRemaining: "n/a",
				State:        "target",
			})
		}

		memberCount := 0
		if members != nil {
			memberCount = members.MemberCount()
		}

		resp := DebugResponse{
			NodeID:         manager.nodeID,
			OwnedCount:     len(owned),
			TargetCount:    len(targets),
			Partitions:     partitions,
			ClusterMembers: memberCount,
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(resp)
	}
}
