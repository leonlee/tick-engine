package partition

import (
	"context"
	"sync"
	"testing"
	"time"
)

// --- Mock implementations for Manager tests ---

// mockLeaseStore implements LeaseManager for unit tests.
type mockLeaseStore struct {
	mu          sync.Mutex
	leases      map[int]mockLease // partitionID -> lease
	acquireFn   func(partitionID int, holderID string) (int64, error)
	renewAllFn  func(holderID string) ([]RenewResult, error)
	releaseAllFn func(holderID string) error

	acquireCalls   int
	renewAllCalls  int
	releaseAllCalls int
}

type mockLease struct {
	holder       string
	fencingToken int64
	expiresAt    time.Time
}

func newMockLeaseStore() *mockLeaseStore {
	return &mockLeaseStore{
		leases: make(map[int]mockLease),
	}
}

func (m *mockLeaseStore) Acquire(_ context.Context, partitionID int, holderID string, ttl time.Duration) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.acquireCalls++

	if m.acquireFn != nil {
		return m.acquireFn(partitionID, holderID)
	}

	existing, exists := m.leases[partitionID]
	if exists && existing.holder != holderID && existing.expiresAt.After(time.Now()) {
		return 0, ErrLeaseHeldByOther
	}

	var token int64 = 1
	if exists {
		token = existing.fencingToken + 1
	}

	m.leases[partitionID] = mockLease{
		holder:       holderID,
		fencingToken: token,
		expiresAt:    time.Now().Add(ttl),
	}
	return token, nil
}

func (m *mockLeaseStore) RenewAll(_ context.Context, holderID string, ttl time.Duration) ([]RenewResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.renewAllCalls++

	if m.renewAllFn != nil {
		return m.renewAllFn(holderID)
	}

	var results []RenewResult
	for pid, lease := range m.leases {
		if lease.holder == holderID && lease.expiresAt.After(time.Now()) {
			newExpiry := time.Now().Add(ttl)
			m.leases[pid] = mockLease{
				holder:       holderID,
				fencingToken: lease.fencingToken,
				expiresAt:    newExpiry,
			}
			results = append(results, RenewResult{
				PartitionID:  pid,
				FencingToken: lease.fencingToken,
				ExpiresAt:    newExpiry,
			})
		}
	}
	return results, nil
}

func (m *mockLeaseStore) ReleaseAll(_ context.Context, holderID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.releaseAllCalls++

	if m.releaseAllFn != nil {
		return m.releaseAllFn(holderID)
	}

	for pid, lease := range m.leases {
		if lease.holder == holderID {
			lease.expiresAt = time.Now().Add(-1 * time.Second)
			m.leases[pid] = lease
		}
	}
	return nil
}

// mockRing implements PartitionRing for unit tests.
type mockRing struct {
	mu         sync.Mutex
	partitions map[string][]int // nodeID -> partition IDs
}

func newMockRing() *mockRing {
	return &mockRing{
		partitions: make(map[string][]int),
	}
}

func (r *mockRing) SetPartitions(nodeID string, pids []int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.partitions[nodeID] = pids
}

func (r *mockRing) PartitionsForNode(nodeID string) []int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.partitions[nodeID]
}

// --- Tests ---

func TestManagerStartupDelay(t *testing.T) {
	store := newMockLeaseStore()
	ring := newMockRing()
	ring.SetPartitions("node-1", []int{0, 1, 2})

	cfg := ManagerConfig{
		TTL:           30 * time.Second,
		RenewInterval: 100 * time.Millisecond,
		StartupDelay:  200 * time.Millisecond,
		NodeID:        "node-1",
	}

	mgr := NewManager(cfg, store, ring, nil)

	// Start in background.
	startTime := time.Now()
	done := make(chan error, 1)
	go func() {
		done <- mgr.Start(context.Background())
	}()

	// Wait a bit less than startup delay and verify no acquisitions yet.
	time.Sleep(100 * time.Millisecond)
	store.mu.Lock()
	calls := store.acquireCalls
	store.mu.Unlock()
	if calls > 0 {
		t.Errorf("Acquire was called before startup delay elapsed (%d calls)", calls)
	}

	// Wait for start to complete.
	if err := <-done; err != nil {
		t.Fatalf("Start() error: %v", err)
	}
	elapsed := time.Since(startTime)

	if elapsed < 200*time.Millisecond {
		t.Errorf("Start() returned in %v, expected >= 200ms startup delay", elapsed)
	}

	// Verify acquisitions happened.
	store.mu.Lock()
	calls = store.acquireCalls
	store.mu.Unlock()
	if calls == 0 {
		t.Error("Acquire was never called after startup delay")
	}

	// Cleanup.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := mgr.Stop(ctx); err != nil {
		t.Fatalf("Stop() error: %v", err)
	}
}

func TestManagerStartupDelayCancellation(t *testing.T) {
	store := newMockLeaseStore()
	ring := newMockRing()
	ring.SetPartitions("node-1", []int{0, 1, 2})

	cfg := ManagerConfig{
		TTL:           30 * time.Second,
		RenewInterval: 5 * time.Second,
		StartupDelay:  5 * time.Second, // Long delay
		NodeID:        "node-1",
	}

	mgr := NewManager(cfg, store, ring, nil)

	// Cancel context immediately.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := mgr.Start(ctx)
	if err != context.Canceled {
		t.Errorf("Start() with cancelled context: err = %v, want context.Canceled", err)
	}

	// No acquisitions should have happened.
	store.mu.Lock()
	calls := store.acquireCalls
	store.mu.Unlock()
	if calls > 0 {
		t.Errorf("Acquire called despite cancelled context (%d calls)", calls)
	}
}

func TestManagerInitialAcquisition(t *testing.T) {
	store := newMockLeaseStore()
	ring := newMockRing()
	ring.SetPartitions("node-1", []int{0, 1, 2, 3, 4})

	cfg := ManagerConfig{
		TTL:           30 * time.Second,
		RenewInterval: 100 * time.Millisecond,
		StartupDelay:  1 * time.Millisecond, // Minimal delay for fast test
		NodeID:        "node-1",
	}

	mgr := NewManager(cfg, store, ring, nil)

	if err := mgr.Start(context.Background()); err != nil {
		t.Fatalf("Start() error: %v", err)
	}

	// Verify all 5 target partitions are owned.
	owned := mgr.OwnedPartitions()
	if len(owned) != 5 {
		t.Errorf("owned %d partitions, want 5", len(owned))
	}

	// Verify fencing tokens are set.
	for _, o := range owned {
		if o.FencingToken < 1 {
			t.Errorf("partition %d fencing token = %d, want >= 1", o.PartitionID, o.FencingToken)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := mgr.Stop(ctx); err != nil {
		t.Fatalf("Stop() error: %v", err)
	}
}

func TestManagerRenewalLoop(t *testing.T) {
	store := newMockLeaseStore()
	ring := newMockRing()
	ring.SetPartitions("node-1", []int{0, 1})

	cfg := ManagerConfig{
		TTL:           30 * time.Second,
		RenewInterval: 50 * time.Millisecond, // Fast for testing
		StartupDelay:  1 * time.Millisecond,
		NodeID:        "node-1",
	}

	mgr := NewManager(cfg, store, ring, nil)

	if err := mgr.Start(context.Background()); err != nil {
		t.Fatalf("Start() error: %v", err)
	}

	// Wait for a few renewal cycles.
	time.Sleep(200 * time.Millisecond)

	store.mu.Lock()
	renewCalls := store.renewAllCalls
	store.mu.Unlock()

	if renewCalls < 2 {
		t.Errorf("RenewAll called %d times, expected >= 2 renewal cycles", renewCalls)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := mgr.Stop(ctx); err != nil {
		t.Fatalf("Stop() error: %v", err)
	}
}

func TestManagerPassiveRebalance(t *testing.T) {
	store := newMockLeaseStore()
	ring := newMockRing()

	// Initially node-1 owns partitions 0, 1, 2, 3, 4.
	ring.SetPartitions("node-1", []int{0, 1, 2, 3, 4})

	cfg := ManagerConfig{
		TTL:           30 * time.Second,
		RenewInterval: 50 * time.Millisecond,
		StartupDelay:  1 * time.Millisecond,
		NodeID:        "node-1",
	}

	mgr := NewManager(cfg, store, ring, nil)

	if err := mgr.Start(context.Background()); err != nil {
		t.Fatalf("Start() error: %v", err)
	}

	// Verify initial ownership.
	if count := mgr.ownedCount(); count != 5 {
		t.Fatalf("initial owned count = %d, want 5", count)
	}

	// Simulate ring recalculation: now node-1 only targets 0, 1, 2.
	// Partitions 3 and 4 now belong to another node.
	ring.SetPartitions("node-1", []int{0, 1, 2})

	// Wait for renewal cycle to detect the rebalance.
	time.Sleep(200 * time.Millisecond)

	// Verify: partitions 3 and 4 should be dropped (passive rebalance).
	owned := mgr.OwnedPartitions()
	ownedSet := make(map[int]bool)
	for _, o := range owned {
		ownedSet[o.PartitionID] = true
	}

	if len(owned) != 3 {
		t.Errorf("after rebalance: owned %d partitions, want 3", len(owned))
	}
	for _, expected := range []int{0, 1, 2} {
		if !ownedSet[expected] {
			t.Errorf("after rebalance: expected to still own partition %d", expected)
		}
	}
	for _, dropped := range []int{3, 4} {
		if ownedSet[dropped] {
			t.Errorf("after rebalance: partition %d should have been dropped", dropped)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := mgr.Stop(ctx); err != nil {
		t.Fatalf("Stop() error: %v", err)
	}
}

func TestManagerGracefulShutdown(t *testing.T) {
	store := newMockLeaseStore()
	ring := newMockRing()
	ring.SetPartitions("node-1", []int{0, 1, 2})

	cfg := ManagerConfig{
		TTL:           30 * time.Second,
		RenewInterval: 100 * time.Millisecond,
		StartupDelay:  1 * time.Millisecond,
		NodeID:        "node-1",
	}

	mgr := NewManager(cfg, store, ring, nil)

	if err := mgr.Start(context.Background()); err != nil {
		t.Fatalf("Start() error: %v", err)
	}

	// Verify partitions are owned.
	if count := mgr.ownedCount(); count != 3 {
		t.Fatalf("owned count before shutdown = %d, want 3", count)
	}

	// Stop the manager.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := mgr.Stop(ctx); err != nil {
		t.Fatalf("Stop() error: %v", err)
	}

	// Verify ReleaseAll was called.
	store.mu.Lock()
	releaseCalls := store.releaseAllCalls
	store.mu.Unlock()
	if releaseCalls != 1 {
		t.Errorf("ReleaseAll called %d times on shutdown, want 1", releaseCalls)
	}

	// Verify owned map is cleared.
	if count := mgr.ownedCount(); count != 0 {
		t.Errorf("owned count after shutdown = %d, want 0", count)
	}
}

func TestManagerOnStaleToken(t *testing.T) {
	store := newMockLeaseStore()
	ring := newMockRing()
	ring.SetPartitions("node-1", []int{0, 1, 2})

	cfg := ManagerConfig{
		TTL:           30 * time.Second,
		RenewInterval: 1 * time.Second, // Slow so no interference
		StartupDelay:  1 * time.Millisecond,
		NodeID:        "node-1",
	}

	mgr := NewManager(cfg, store, ring, nil)

	if err := mgr.Start(context.Background()); err != nil {
		t.Fatalf("Start() error: %v", err)
	}

	// Verify partition 1 is owned.
	token, ok := mgr.FencingToken(1)
	if !ok {
		t.Fatal("partition 1 should be owned before OnStaleToken")
	}
	if token < 1 {
		t.Errorf("partition 1 fencing token = %d, want >= 1", token)
	}

	// Simulate stale token detection.
	mgr.OnStaleToken(1)

	// Verify partition 1 was re-acquired with a new (higher) token.
	newToken, ok := mgr.FencingToken(1)
	if !ok {
		t.Fatal("partition 1 should be re-acquired after OnStaleToken")
	}
	if newToken <= token {
		t.Errorf("new fencing token %d should be > old token %d", newToken, token)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := mgr.Stop(ctx); err != nil {
		t.Fatalf("Stop() error: %v", err)
	}
}

func TestManagerOnStaleTokenFailedReacquire(t *testing.T) {
	store := newMockLeaseStore()
	ring := newMockRing()
	ring.SetPartitions("node-1", []int{0, 1})

	cfg := ManagerConfig{
		TTL:           30 * time.Second,
		RenewInterval: 1 * time.Second,
		StartupDelay:  1 * time.Millisecond,
		NodeID:        "node-1",
	}

	mgr := NewManager(cfg, store, ring, nil)

	if err := mgr.Start(context.Background()); err != nil {
		t.Fatalf("Start() error: %v", err)
	}

	// Override acquire to fail for partition 1.
	store.mu.Lock()
	store.acquireFn = func(partitionID int, holderID string) (int64, error) {
		if partitionID == 1 {
			return 0, ErrLeaseHeldByOther
		}
		return 1, nil
	}
	store.mu.Unlock()

	// Trigger stale token on partition 1.
	mgr.OnStaleToken(1)

	// Partition 1 should NOT be in owned (re-acquisition failed).
	_, ok := mgr.FencingToken(1)
	if ok {
		t.Error("partition 1 should not be owned after failed re-acquisition")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := mgr.Stop(ctx); err != nil {
		t.Fatalf("Stop() error: %v", err)
	}
}

func TestManagerFencingTokenLookup(t *testing.T) {
	store := newMockLeaseStore()
	ring := newMockRing()
	ring.SetPartitions("node-1", []int{5, 10})

	cfg := ManagerConfig{
		TTL:           30 * time.Second,
		RenewInterval: 1 * time.Second,
		StartupDelay:  1 * time.Millisecond,
		NodeID:        "node-1",
	}

	mgr := NewManager(cfg, store, ring, nil)

	if err := mgr.Start(context.Background()); err != nil {
		t.Fatalf("Start() error: %v", err)
	}

	// Owned partition returns token.
	token, ok := mgr.FencingToken(5)
	if !ok {
		t.Error("FencingToken(5) should return true for owned partition")
	}
	if token < 1 {
		t.Errorf("FencingToken(5) = %d, want >= 1", token)
	}

	// Unowned partition returns false.
	_, ok = mgr.FencingToken(99)
	if ok {
		t.Error("FencingToken(99) should return false for unowned partition")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := mgr.Stop(ctx); err != nil {
		t.Fatalf("Stop() error: %v", err)
	}
}

func TestManagerAcquiresNewTargetsOnRenewalCycle(t *testing.T) {
	store := newMockLeaseStore()
	ring := newMockRing()

	// Start with 2 partitions.
	ring.SetPartitions("node-1", []int{0, 1})

	cfg := ManagerConfig{
		TTL:           30 * time.Second,
		RenewInterval: 50 * time.Millisecond,
		StartupDelay:  1 * time.Millisecond,
		NodeID:        "node-1",
	}

	mgr := NewManager(cfg, store, ring, nil)

	if err := mgr.Start(context.Background()); err != nil {
		t.Fatalf("Start() error: %v", err)
	}

	if count := mgr.ownedCount(); count != 2 {
		t.Fatalf("initial owned = %d, want 2", count)
	}

	// Ring now assigns more partitions to node-1 (e.g., after another node leaves).
	ring.SetPartitions("node-1", []int{0, 1, 2, 3})

	// Wait for renewal cycle to pick up new targets.
	time.Sleep(200 * time.Millisecond)

	if count := mgr.ownedCount(); count != 4 {
		t.Errorf("after new targets: owned = %d, want 4", count)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := mgr.Stop(ctx); err != nil {
		t.Fatalf("Stop() error: %v", err)
	}
}
