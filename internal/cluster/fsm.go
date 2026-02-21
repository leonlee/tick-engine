package cluster

import (
	"encoding/json"
	"fmt"
	"io"
	"sync"

	"github.com/hashicorp/raft"
)

// fsmCommand is the command structure applied to the Raft log.
type fsmCommand struct {
	Action string `json:"action"` // "join" or "leave"
	Member Member `json:"member"`
}

// MembershipFSM is a Raft finite state machine that tracks cluster membership.
// It maintains a consistent view of which nodes are in the cluster and fires
// an onChange callback whenever membership changes, enabling downstream
// recalculation of partition-to-node assignment via consistent hashing.
type MembershipFSM struct {
	mu       sync.RWMutex
	members  map[string]Member
	onChange func([]Member)
}

// NewMembershipFSM creates a new MembershipFSM with the given onChange callback.
// The callback is invoked on every membership change with the full current
// member list. It may be nil if no notification is needed.
func NewMembershipFSM(onChange func([]Member)) *MembershipFSM {
	return &MembershipFSM{
		members:  make(map[string]Member),
		onChange: onChange,
	}
}

// Apply implements raft.FSM. It decodes a membership command from the Raft
// log entry and updates the member set accordingly. The onChange callback
// is invoked synchronously after each change to ensure the consistent
// hashing ring is always up-to-date with the FSM state.
func (m *MembershipFSM) Apply(log *raft.Log) interface{} {
	var cmd fsmCommand
	if err := json.Unmarshal(log.Data, &cmd); err != nil {
		return fmt.Errorf("fsm apply: unmarshal command: %w", err)
	}

	m.mu.Lock()
	switch cmd.Action {
	case "join":
		m.members[cmd.Member.ID] = cmd.Member
	case "leave":
		delete(m.members, cmd.Member.ID)
	default:
		m.mu.Unlock()
		return fmt.Errorf("fsm apply: unknown action %q", cmd.Action)
	}

	members := m.membersLocked()
	m.mu.Unlock()

	if m.onChange != nil {
		m.onChange(members)
	}

	return nil
}

// Snapshot implements raft.FSM. It returns a snapshot of the current membership
// state that can be persisted for Raft log compaction.
func (m *MembershipFSM) Snapshot() (raft.FSMSnapshot, error) {
	m.mu.RLock()
	members := m.membersLocked()
	m.mu.RUnlock()

	data, err := json.Marshal(members)
	if err != nil {
		return nil, fmt.Errorf("fsm snapshot: marshal members: %w", err)
	}
	return &membershipSnapshot{data: data}, nil
}

// Restore implements raft.FSM. It reads a snapshot and replaces the current
// membership state with the snapshot contents.
func (m *MembershipFSM) Restore(reader io.ReadCloser) error {
	defer reader.Close()

	data, err := io.ReadAll(reader)
	if err != nil {
		return fmt.Errorf("fsm restore: read snapshot: %w", err)
	}

	var members []Member
	if err := json.Unmarshal(data, &members); err != nil {
		return fmt.Errorf("fsm restore: unmarshal members: %w", err)
	}

	m.mu.Lock()
	m.members = make(map[string]Member, len(members))
	for _, member := range members {
		m.members[member.ID] = member
	}
	restored := m.membersLocked()
	m.mu.Unlock()

	if m.onChange != nil {
		m.onChange(restored)
	}

	return nil
}

// Members returns a copy of the current member list.
func (m *MembershipFSM) Members() []Member {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.membersLocked()
}

// membersLocked returns a slice of current members. Caller must hold at least
// a read lock on m.mu.
func (m *MembershipFSM) membersLocked() []Member {
	members := make([]Member, 0, len(m.members))
	for _, member := range m.members {
		members = append(members, member)
	}
	return members
}

// membershipSnapshot implements raft.FSMSnapshot for membership state.
type membershipSnapshot struct {
	data []byte
}

// Persist writes the snapshot data to the given sink.
func (s *membershipSnapshot) Persist(sink raft.SnapshotSink) error {
	if _, err := sink.Write(s.data); err != nil {
		sink.Cancel()
		return fmt.Errorf("snapshot persist: write: %w", err)
	}
	return sink.Close()
}

// Release is a no-op for this snapshot type.
func (s *membershipSnapshot) Release() {}
