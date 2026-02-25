package partition

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/tickengine/tick-engine/internal/observability"
)

// ownedLease tracks a held partition lease with its fencing token and expiry.
type ownedLease struct {
	FencingToken int64
	ExpiresAt    time.Time
}

// OwnedPartition represents a partition owned by this node, exposed for
// the debug endpoint and for future phases to query ownership.
type OwnedPartition struct {
	PartitionID  int
	FencingToken int64
	ExpiresAt    time.Time
}

// ManagerConfig configures the lease lifecycle manager.
type ManagerConfig struct {
	TTL           time.Duration // Lease TTL. Default: 30s per CONTEXT.md.
	RenewInterval time.Duration // Renewal loop interval. Default: 5s per CONTEXT.md.
	StartupDelay  time.Duration // Delay before competing for leases. Default: 3s (within 2-5s per CONTEXT.md).
	NodeID        string        // Unique node identifier.
}

// LeaseAcquirer abstracts lease acquisition for testing.
type LeaseAcquirer interface {
	Acquire(ctx context.Context, partitionID int, holderID string, ttl time.Duration) (int64, error)
}

// LeaseRenewer abstracts batch lease renewal for testing.
type LeaseRenewer interface {
	RenewAll(ctx context.Context, holderID string, ttl time.Duration) ([]RenewResult, error)
}

// LeaseReleaser abstracts lease release for testing.
type LeaseReleaser interface {
	ReleaseAll(ctx context.Context, holderID string) error
}

// LeaseManager combines all lease operations needed by the Manager.
type LeaseManager interface {
	LeaseAcquirer
	LeaseRenewer
	LeaseReleaser
}

// PartitionChangeListener receives callbacks when partitions are acquired or lost.
// Implemented by scheduler.WheelManager to manage per-partition wheel lifecycle.
type PartitionChangeListener interface {
	OnPartitionAcquired(ctx context.Context, partitionID int)
	OnPartitionLost(partitionID int)
}

// PartitionRing abstracts the consistent hashing ring for testing.
type PartitionRing interface {
	PartitionsForNode(nodeID string) []int
}

// Manager orchestrates the lease lifecycle for a scheduler node.
// It determines which partitions to own (via Ring), acquires them (via LeaseStore),
// renews them periodically, and releases them on shutdown.
type Manager struct {
	nodeID   string
	ring     PartitionRing
	store    LeaseManager
	cfg      ManagerConfig
	logger   *slog.Logger
	listener PartitionChangeListener // optional, nil-safe

	mu     sync.RWMutex
	owned  map[int]ownedLease // partitionID -> lease info
	stopCh chan struct{}
	doneCh chan struct{}
}

// SetPartitionChangeListener registers a callback for partition lifecycle events.
func (m *Manager) SetPartitionChangeListener(listener PartitionChangeListener) {
	m.listener = listener
}

// NewManager creates a new lease lifecycle manager.
func NewManager(cfg ManagerConfig, store LeaseManager, ring PartitionRing, logger *slog.Logger) *Manager {
	if logger == nil {
		logger = slog.Default()
	}
	return &Manager{
		nodeID: cfg.NodeID,
		ring:   ring,
		store:  store,
		cfg:    cfg,
		logger: logger,
		owned:  make(map[int]ownedLease),
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}
}

// Start begins the lease lifecycle. It waits for StartupDelay (to allow node
// stabilization per CONTEXT.md), performs initial partition acquisition, and
// starts the periodic renewal loop. The ctx parameter controls cancellation
// during the startup delay.
func (m *Manager) Start(ctx context.Context) error {
	m.logger.Info("lease manager starting",
		"node_id", m.nodeID,
		"startup_delay", m.cfg.StartupDelay,
		"ttl", m.cfg.TTL,
		"renew_interval", m.cfg.RenewInterval,
	)

	// 1. Wait StartupDelay (2-5s per CONTEXT.md) before competing for leases.
	select {
	case <-time.After(m.cfg.StartupDelay):
	case <-ctx.Done():
		return ctx.Err()
	case <-m.stopCh:
		return nil
	}

	// 2. Perform initial partition acquisition.
	m.acquireTargetPartitions(ctx)

	// 3. Start renewal goroutine.
	go m.renewalLoop()

	m.logger.Info("lease manager started",
		"node_id", m.nodeID,
		"owned_count", m.ownedCount(),
	)
	return nil
}

// Stop gracefully shuts down the lease manager. It stops the renewal loop,
// waits for it to exit, and releases all leases immediately so other nodes
// can pick them up without waiting for TTL (per CONTEXT.md).
func (m *Manager) Stop(ctx context.Context) error {
	m.logger.Info("lease manager stopping", "node_id", m.nodeID)

	// 1. Signal renewal goroutine to stop.
	close(m.stopCh)

	// 2. Wait for goroutine to exit.
	<-m.doneCh

	// 3. Notify listener of all owned partitions being lost before releasing leases.
	if m.listener != nil {
		m.mu.RLock()
		for pid := range m.owned {
			m.listener.OnPartitionLost(pid)
		}
		m.mu.RUnlock()
	}

	// 4. Release all leases immediately (per CONTEXT.md graceful shutdown).
	// Count owned partitions before release for metric tracking.
	m.mu.RLock()
	releasedCount := len(m.owned)
	m.mu.RUnlock()

	if err := m.store.ReleaseAll(ctx, m.nodeID); err != nil {
		m.logger.Error("failed to release all leases on shutdown",
			"node_id", m.nodeID,
			"error", err,
		)
		return fmt.Errorf("release all leases on shutdown: %w", err)
	}

	// Record lease churn for each released partition.
	for i := 0; i < releasedCount; i++ {
		observability.LeaseChurnTotal.WithLabelValues("released").Inc()
	}

	// 4. Clear owned map.
	m.mu.Lock()
	m.owned = make(map[int]ownedLease)
	m.mu.Unlock()

	m.logger.Info("lease manager stopped", "node_id", m.nodeID)
	return nil
}

// OwnedPartitions returns current owned partitions with fencing tokens.
// Used by the debug endpoint and by future phases to query which partitions
// this node is responsible for.
func (m *Manager) OwnedPartitions() []OwnedPartition {
	m.mu.RLock()
	defer m.mu.RUnlock()

	result := make([]OwnedPartition, 0, len(m.owned))
	for pid, lease := range m.owned {
		result = append(result, OwnedPartition{
			PartitionID:  pid,
			FencingToken: lease.FencingToken,
			ExpiresAt:    lease.ExpiresAt,
		})
	}
	return result
}

// FencingToken returns the current fencing token for a partition, or false
// if not owned. Used by future phases when calling FencedExec.
func (m *Manager) FencingToken(partitionID int) (int64, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	lease, ok := m.owned[partitionID]
	if !ok {
		return 0, false
	}
	return lease.FencingToken, true
}

// OnStaleToken is called when FencedExec returns ErrStaleFencingToken.
// Per CONTEXT.md: "On stale token detection: stop processing that partition,
// then attempt to re-acquire the lease. If successful, resume with new token."
func (m *Manager) OnStaleToken(partitionID int) {
	m.logger.Warn("stale fencing token detected, attempting re-acquisition",
		"node_id", m.nodeID,
		"partition_id", partitionID,
	)

	// 1. Remove from owned map.
	m.mu.Lock()
	delete(m.owned, partitionID)
	m.mu.Unlock()
	observability.LeaseChurnTotal.WithLabelValues("expired").Inc()

	// 2. Attempt re-acquisition.
	token, err := m.store.Acquire(context.Background(), partitionID, m.nodeID, m.cfg.TTL)
	if err != nil {
		m.logger.Warn("failed to re-acquire partition after stale token",
			"node_id", m.nodeID,
			"partition_id", partitionID,
			"error", err,
		)
		return
	}

	// 3. Add back with new token.
	m.mu.Lock()
	m.owned[partitionID] = ownedLease{
		FencingToken: token,
		ExpiresAt:    time.Now().Add(m.cfg.TTL),
	}
	m.mu.Unlock()
	observability.LeaseChurnTotal.WithLabelValues("acquired").Inc()

	m.logger.Info("re-acquired partition after stale token",
		"node_id", m.nodeID,
		"partition_id", partitionID,
		"new_fencing_token", token,
	)
}

// renewalLoop runs every RenewInterval and handles:
// 1. Batch renewal of all held leases
// 2. Removal of expired leases from owned map
// 3. Passive rebalancing (stop tracking non-target partitions)
// 4. Acquisition of new target partitions
func (m *Manager) renewalLoop() {
	defer close(m.doneCh)

	ticker := time.NewTicker(m.cfg.RenewInterval)
	defer ticker.Stop()

	for {
		select {
		case <-m.stopCh:
			return
		case <-ticker.C:
			m.renewCycle()
		}
	}
}

// renewCycle performs one iteration of the renewal loop.
func (m *Manager) renewCycle() {
	ctx := context.Background()

	// 1. Batch renew all held leases via the dedicated lease pool.
	results, err := m.store.RenewAll(ctx, m.nodeID, m.cfg.TTL)
	if err != nil {
		m.logger.Error("lease renewal failed",
			"node_id", m.nodeID,
			"error", err,
		)
		return
	}

	// Build set of renewed partition IDs.
	renewed := make(map[int]RenewResult, len(results))
	for _, r := range results {
		renewed[r.PartitionID] = r
	}

	m.mu.Lock()

	// 2. Update owned map from RenewResult: refresh fencing tokens and expiry.
	for pid, r := range renewed {
		m.owned[pid] = ownedLease{
			FencingToken: r.FencingToken,
			ExpiresAt:    r.ExpiresAt,
		}
	}

	// 3. Check for partitions that were in owned but NOT in RenewAll result.
	// These have expired. Remove from owned map.
	var expiredPIDs []int
	for pid := range m.owned {
		if _, ok := renewed[pid]; !ok {
			m.logger.Warn("partition lease expired, removing from owned",
				"node_id", m.nodeID,
				"partition_id", pid,
			)
			delete(m.owned, pid)
			observability.LeaseChurnTotal.WithLabelValues("expired").Inc()
			expiredPIDs = append(expiredPIDs, pid)
		}
	}

	// 4. Passive rebalancing: check which owned partitions are no longer in
	// the ring's target list. Per CONTEXT.md: "existing owners do NOT
	// proactively release. New node waits for natural TTL expiry." We simply
	// stop tracking them (remove from owned) and do NOT call Release. They
	// will expire naturally via TTL.
	targetSet := m.targetPartitionSet()
	var rebalancedPIDs []int
	for pid := range m.owned {
		if _, isTarget := targetSet[pid]; !isTarget {
			m.logger.Info("partition no longer targets this node, stopping renewal (passive rebalance)",
				"node_id", m.nodeID,
				"partition_id", pid,
			)
			delete(m.owned, pid)
			observability.LeaseChurnTotal.WithLabelValues("released").Inc()
			rebalancedPIDs = append(rebalancedPIDs, pid)
		}
	}

	m.mu.Unlock()

	// Notify listener of lost partitions (outside lock to avoid deadlock).
	if m.listener != nil {
		for _, pid := range expiredPIDs {
			m.listener.OnPartitionLost(pid)
		}
		for _, pid := range rebalancedPIDs {
			m.listener.OnPartitionLost(pid)
		}
	}

	// 5. Attempt to acquire new target partitions not yet owned.
	m.acquireTargetPartitions(ctx)
}

// acquireTargetPartitions tries to acquire all partitions that the ring says
// this node should own but doesn't yet hold. Failures with ErrLeaseHeldByOther
// are expected (previous owner's lease hasn't expired yet) and are silently
// ignored -- they will be retried on the next renewal cycle.
func (m *Manager) acquireTargetPartitions(ctx context.Context) {
	targets := m.ring.PartitionsForNode(m.nodeID)

	m.mu.RLock()
	ownedCopy := make(map[int]struct{}, len(m.owned))
	for pid := range m.owned {
		ownedCopy[pid] = struct{}{}
	}
	m.mu.RUnlock()

	var acquired, failed int
	for _, pid := range targets {
		if _, alreadyOwned := ownedCopy[pid]; alreadyOwned {
			continue
		}

		token, err := m.store.Acquire(ctx, pid, m.nodeID, m.cfg.TTL)
		if err != nil {
			if err == ErrLeaseHeldByOther {
				failed++
				continue
			}
			m.logger.Error("unexpected error acquiring partition",
				"node_id", m.nodeID,
				"partition_id", pid,
				"error", err,
			)
			failed++
			continue
		}

		m.mu.Lock()
		m.owned[pid] = ownedLease{
			FencingToken: token,
			ExpiresAt:    time.Now().Add(m.cfg.TTL),
		}
		m.mu.Unlock()
		observability.LeaseChurnTotal.WithLabelValues("acquired").Inc()
		acquired++

		// Notify listener of partition acquisition (non-blocking, in goroutine).
		if m.listener != nil {
			go m.listener.OnPartitionAcquired(ctx, pid)
		}
	}

	if acquired > 0 || failed > 0 {
		m.logger.Info("partition acquisition complete",
			"node_id", m.nodeID,
			"acquired", acquired,
			"failed", failed,
			"total_owned", m.ownedCount(),
		)
	}
}

// targetPartitionSet returns a set of partition IDs that the ring says
// this node should own. Caller should hold no locks (ring is thread-safe).
func (m *Manager) targetPartitionSet() map[int]struct{} {
	targets := m.ring.PartitionsForNode(m.nodeID)
	set := make(map[int]struct{}, len(targets))
	for _, pid := range targets {
		set[pid] = struct{}{}
	}
	return set
}

// ownedCount returns the number of currently owned partitions.
func (m *Manager) ownedCount() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.owned)
}
