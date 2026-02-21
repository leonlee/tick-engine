// Package cluster provides embedded Raft-based cluster membership tracking
// and notifications for partition-to-node assignment changes.
package cluster

// Member represents a node in the cluster.
type Member struct {
	ID      string // Unique node identifier
	Address string // Raft transport address
}

// MembershipChange describes a cluster membership change event.
type MembershipChange struct {
	Type    ChangeType
	Member  Member
	Members []Member // Full member list after change
}

// ChangeType indicates the type of membership change.
type ChangeType int

const (
	// MemberJoined indicates a node joined the cluster.
	MemberJoined ChangeType = iota
	// MemberLeft indicates a node left the cluster.
	MemberLeft
)

// String returns the human-readable name of the change type.
func (c ChangeType) String() string {
	switch c {
	case MemberJoined:
		return "joined"
	case MemberLeft:
		return "left"
	default:
		return "unknown"
	}
}
