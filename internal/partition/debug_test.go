package partition

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// mockMemberCounter implements MemberCounter for testing.
type mockMemberCounter struct {
	count int
}

func (m *mockMemberCounter) MemberCount() int {
	return m.count
}

func TestDebugHandler_ReturnsJSON(t *testing.T) {
	store := newMockLeaseStore()
	ring := newMockRing()
	ring.SetPartitions("node-1", []int{0, 1, 2, 3, 4})

	cfg := ManagerConfig{
		TTL:           30 * time.Second,
		RenewInterval: 1 * time.Second,
		StartupDelay:  1 * time.Millisecond,
		NodeID:        "node-1",
	}

	mgr := NewManager(cfg, store, ring, nil)
	if err := mgr.Start(t.Context()); err != nil {
		t.Fatalf("Start() error: %v", err)
	}
	defer func() {
		_ = mgr.Stop(t.Context())
	}()

	members := &mockMemberCounter{count: 3}
	handler := DebugHandler(mgr, ring, members)

	req := httptest.NewRequest(http.MethodGet, "/debug/leases", nil)
	w := httptest.NewRecorder()
	handler(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("status code = %d, want %d", w.Code, http.StatusOK)
	}

	contentType := w.Header().Get("Content-Type")
	if contentType != "application/json" {
		t.Errorf("Content-Type = %q, want %q", contentType, "application/json")
	}

	var resp DebugResponse
	if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}

	if resp.NodeID != "node-1" {
		t.Errorf("node_id = %q, want %q", resp.NodeID, "node-1")
	}
	if resp.OwnedCount != 5 {
		t.Errorf("owned_count = %d, want 5", resp.OwnedCount)
	}
	if resp.TargetCount != 5 {
		t.Errorf("target_count = %d, want 5", resp.TargetCount)
	}
	if resp.ClusterMembers != 3 {
		t.Errorf("cluster_members = %d, want 3", resp.ClusterMembers)
	}
	if len(resp.Partitions) != 5 {
		t.Errorf("partitions count = %d, want 5", len(resp.Partitions))
	}

	// All partitions should be in "owned" state.
	for _, p := range resp.Partitions {
		if p.State != "owned" {
			t.Errorf("partition %d state = %q, want %q", p.PartitionID, p.State, "owned")
		}
		if p.FencingToken < 1 {
			t.Errorf("partition %d fencing_token = %d, want >= 1", p.PartitionID, p.FencingToken)
		}
		if p.TTLRemaining == "expired" || p.TTLRemaining == "n/a" {
			t.Errorf("partition %d ttl_remaining = %q, should be a positive duration", p.PartitionID, p.TTLRemaining)
		}
	}
}

func TestDebugHandler_TargetNotYetAcquired(t *testing.T) {
	store := newMockLeaseStore()
	ring := newMockRing()

	// node-1 targets partitions 0, 1, 2, but we'll only manually set it to own 0.
	ring.SetPartitions("node-1", []int{0, 1, 2})

	// Make partitions 1, 2 held by another node so node-1 can't acquire them.
	store.mu.Lock()
	store.leases[1] = mockLease{holder: "node-2", fencingToken: 1, expiresAt: time.Now().Add(30 * time.Second)}
	store.leases[2] = mockLease{holder: "node-2", fencingToken: 1, expiresAt: time.Now().Add(30 * time.Second)}
	store.mu.Unlock()

	cfg := ManagerConfig{
		TTL:           30 * time.Second,
		RenewInterval: 1 * time.Second,
		StartupDelay:  1 * time.Millisecond,
		NodeID:        "node-1",
	}

	mgr := NewManager(cfg, store, ring, nil)
	if err := mgr.Start(t.Context()); err != nil {
		t.Fatalf("Start() error: %v", err)
	}
	defer func() {
		_ = mgr.Stop(t.Context())
	}()

	handler := DebugHandler(mgr, ring, nil)

	req := httptest.NewRequest(http.MethodGet, "/debug/leases", nil)
	w := httptest.NewRecorder()
	handler(w, req)

	var resp DebugResponse
	if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}

	if resp.OwnedCount != 1 {
		t.Errorf("owned_count = %d, want 1", resp.OwnedCount)
	}
	if resp.TargetCount != 3 {
		t.Errorf("target_count = %d, want 3", resp.TargetCount)
	}

	// Should have 3 partitions total: 1 owned + 2 target.
	if len(resp.Partitions) != 3 {
		t.Errorf("partitions count = %d, want 3", len(resp.Partitions))
	}

	ownedCount := 0
	targetCount := 0
	for _, p := range resp.Partitions {
		switch p.State {
		case "owned":
			ownedCount++
		case "target":
			targetCount++
		}
	}
	if ownedCount != 1 {
		t.Errorf("owned partitions in list = %d, want 1", ownedCount)
	}
	if targetCount != 2 {
		t.Errorf("target partitions in list = %d, want 2", targetCount)
	}
}

func TestDebugHandler_NilMemberCounter(t *testing.T) {
	store := newMockLeaseStore()
	ring := newMockRing()
	ring.SetPartitions("node-1", []int{0})

	cfg := ManagerConfig{
		TTL:           30 * time.Second,
		RenewInterval: 1 * time.Second,
		StartupDelay:  1 * time.Millisecond,
		NodeID:        "node-1",
	}

	mgr := NewManager(cfg, store, ring, nil)
	if err := mgr.Start(t.Context()); err != nil {
		t.Fatalf("Start() error: %v", err)
	}
	defer func() {
		_ = mgr.Stop(t.Context())
	}()

	// Pass nil for members -- should not panic.
	handler := DebugHandler(mgr, ring, nil)

	req := httptest.NewRequest(http.MethodGet, "/debug/leases", nil)
	w := httptest.NewRecorder()
	handler(w, req)

	var resp DebugResponse
	if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}

	if resp.ClusterMembers != 0 {
		t.Errorf("cluster_members = %d, want 0 when member counter is nil", resp.ClusterMembers)
	}
}
