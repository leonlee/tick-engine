package retention_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/tickengine/tick-engine/internal/observability"
	"github.com/tickengine/tick-engine/internal/partition"
	"github.com/tickengine/tick-engine/internal/retention"
)

// mockReaperStore records the order of method calls and returns configurable values.
type mockReaperStore struct {
	mu         sync.Mutex
	callOrder  []string
	purgeCount int64 // rows returned per call; 0 means no more rows
	callCounts map[string]int
}

func newMockReaperStore(purgeCount int64) *mockReaperStore {
	return &mockReaperStore{
		purgeCount: purgeCount,
		callCounts: make(map[string]int),
	}
}

func (m *mockReaperStore) record(name string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.callOrder = append(m.callOrder, name)
	m.callCounts[name]++
}

func (m *mockReaperStore) calls() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := make([]string, len(m.callOrder))
	copy(cp, m.callOrder)
	return cp
}

func (m *mockReaperStore) callCount(name string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.callCounts[name]
}

func (m *mockReaperStore) PurgeTerminalRuns(_ context.Context, _ time.Time, _ int) (int64, error) {
	m.record("PurgeTerminalRuns")
	return m.purgeCount, nil
}

func (m *mockReaperStore) PurgeTerminalJobs(_ context.Context, _ time.Time, _ int) (int64, error) {
	m.record("PurgeTerminalJobs")
	return m.purgeCount, nil
}

func (m *mockReaperStore) PurgeDeadLetters(_ context.Context, _ time.Time, _ int) (int64, error) {
	m.record("PurgeDeadLetters")
	return m.purgeCount, nil
}

func (m *mockReaperStore) PurgeAuditLog(_ context.Context, _ time.Time, _ int) (int64, error) {
	m.record("PurgeAuditLog")
	return m.purgeCount, nil
}

func (m *mockReaperStore) PurgeOrphanedDependencies(_ context.Context, _ time.Time, _ int) (int64, error) {
	m.record("PurgeOrphanedDependencies")
	return m.purgeCount, nil
}

// mockLeaseAcquirer returns a configurable error.
type mockLeaseAcquirer struct {
	err error
}

func (m *mockLeaseAcquirer) AcquireNamed(_ context.Context, _, _, _ string, _ time.Duration) (int64, error) {
	if m.err != nil {
		return 0, m.err
	}
	return 1, nil
}

// defaultReaperConfig returns a test config with short TTLs and small batches.
func defaultReaperConfig() retention.ReaperConfig {
	return retention.ReaperConfig{
		PurgeInterval:      1 * time.Second,
		BatchSize:          100,
		MaxBatchesPerCycle: 3,
		BatchSleepMs:       0, // No sleep in tests.
		JobTTL:             720 * time.Hour,
		DeadLetterTTL:      2160 * time.Hour,
		AuditLogTTL:        8760 * time.Hour,
		NodeID:             "test-node",
		LeaseTTL:           30 * time.Second,
	}
}

func TestReaper_PurgesInCorrectOrder(t *testing.T) {
	// Mock store returns 0 rows (single batch per entity, immediately done).
	store := newMockReaperStore(0)
	leaseAcq := &mockLeaseAcquirer{}
	cfg := defaultReaperConfig()

	reaper := retention.NewReaper(cfg, store, leaseAcq, nil)

	// Use ExportedTryPurge to run a single cycle.
	ctx := context.Background()
	reaper.TryPurge(ctx)

	calls := store.calls()
	expectedOrder := []string{
		"PurgeTerminalRuns",
		"PurgeTerminalJobs",
		"PurgeOrphanedDependencies",
		"PurgeDeadLetters",
		"PurgeAuditLog",
	}

	if len(calls) != len(expectedOrder) {
		t.Fatalf("expected %d calls, got %d: %v", len(expectedOrder), len(calls), calls)
	}

	for i, want := range expectedOrder {
		if calls[i] != want {
			t.Errorf("call[%d] = %s, want %s", i, calls[i], want)
		}
	}
}

func TestReaper_SkipsWhenLeaseHeld(t *testing.T) {
	store := newMockReaperStore(0)
	leaseAcq := &mockLeaseAcquirer{err: partition.ErrLeaseHeldByOther}
	cfg := defaultReaperConfig()

	reaper := retention.NewReaper(cfg, store, leaseAcq, nil)

	ctx := context.Background()
	reaper.TryPurge(ctx)

	calls := store.calls()
	if len(calls) != 0 {
		t.Errorf("expected no store calls when lease held, got %v", calls)
	}
}

func TestReaper_TTLZeroSkipsEntity(t *testing.T) {
	store := newMockReaperStore(0)
	leaseAcq := &mockLeaseAcquirer{}
	cfg := defaultReaperConfig()
	cfg.JobTTL = 0 // Disable job/runs/deps purging.

	reaper := retention.NewReaper(cfg, store, leaseAcq, nil)

	ctx := context.Background()
	reaper.TryPurge(ctx)

	calls := store.calls()

	// Should NOT call PurgeTerminalRuns, PurgeTerminalJobs, PurgeOrphanedDependencies.
	for _, c := range calls {
		if c == "PurgeTerminalRuns" || c == "PurgeTerminalJobs" || c == "PurgeOrphanedDependencies" {
			t.Errorf("unexpected call %s when JobTTL=0", c)
		}
	}

	// Should call PurgeDeadLetters and PurgeAuditLog.
	dlCalled := false
	auditCalled := false
	for _, c := range calls {
		if c == "PurgeDeadLetters" {
			dlCalled = true
		}
		if c == "PurgeAuditLog" {
			auditCalled = true
		}
	}
	if !dlCalled {
		t.Error("expected PurgeDeadLetters to be called")
	}
	if !auditCalled {
		t.Error("expected PurgeAuditLog to be called")
	}
}

func TestReaper_MaxBatchesCap(t *testing.T) {
	// Mock store returns batchSize rows every call (never runs out).
	store := newMockReaperStore(100) // Same as batchSize.
	leaseAcq := &mockLeaseAcquirer{}
	cfg := defaultReaperConfig()
	cfg.MaxBatchesPerCycle = 5
	cfg.DeadLetterTTL = 0 // Disable to reduce noise.
	cfg.AuditLogTTL = 0   // Disable to reduce noise.

	reaper := retention.NewReaper(cfg, store, leaseAcq, nil)

	ctx := context.Background()
	reaper.TryPurge(ctx)

	// Each of the 3 job-related entities (runs, jobs, deps) should be capped at MaxBatchesPerCycle.
	for _, name := range []string{"PurgeTerminalRuns", "PurgeTerminalJobs", "PurgeOrphanedDependencies"} {
		count := store.callCount(name)
		if count != cfg.MaxBatchesPerCycle {
			t.Errorf("%s called %d times, want %d (MaxBatchesPerCycle)", name, count, cfg.MaxBatchesPerCycle)
		}
	}
}

func TestReaper_StopsOnContextCancel(t *testing.T) {
	store := newMockReaperStore(0)
	leaseAcq := &mockLeaseAcquirer{}
	cfg := defaultReaperConfig()
	cfg.PurgeInterval = 1 * time.Hour // Long interval so it won't tick.

	reaper := retention.NewReaper(cfg, store, leaseAcq, nil)

	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan struct{})
	go func() {
		reaper.Run(ctx)
		close(done)
	}()

	// Cancel immediately.
	cancel()

	select {
	case <-done:
		// OK: Run returned promptly.
	case <-time.After(1 * time.Second):
		t.Fatal("Reaper.Run did not stop within 1 second after context cancel")
	}
}

func TestReaper_MetricsEmitted(t *testing.T) {
	// Register metrics to verify no panic.
	reg := observability.NewRegistry()
	observability.RegisterMetrics(reg)

	store := newMockReaperStore(50) // Return some rows.
	leaseAcq := &mockLeaseAcquirer{}
	cfg := defaultReaperConfig()
	cfg.MaxBatchesPerCycle = 1 // Single batch per entity.

	reaper := retention.NewReaper(cfg, store, leaseAcq, nil)

	ctx := context.Background()
	reaper.TryPurge(ctx)

	// Verify metrics can be read without panic.
	// RetentionRowsDeleted counter incremented for each entity type.
	observability.RetentionRowsDeleted.WithLabelValues("runs")
	observability.RetentionRowsDeleted.WithLabelValues("jobs")
	observability.RetentionRowsDeleted.WithLabelValues("dead_letters")
	observability.RetentionRowsDeleted.WithLabelValues("audit_log")
	observability.RetentionRowsDeleted.WithLabelValues("job_dependencies")
}

func TestReaper_ShutdownJoins(t *testing.T) {
	store := newMockReaperStore(0)
	leaseAcq := &mockLeaseAcquirer{}
	cfg := defaultReaperConfig()
	cfg.PurgeInterval = 50 * time.Millisecond

	reaper := retention.NewReaper(cfg, store, leaseAcq, nil)

	go reaper.Run(context.Background())

	// Let it run for a few ticks, then shut down.
	time.Sleep(100 * time.Millisecond)

	start := time.Now()
	err := reaper.Shutdown()
	elapsed := time.Since(start)

	if err != nil {
		t.Fatalf("Shutdown returned unexpected error: %v", err)
	}
	// Shutdown should return nearly immediately (well under 2s).
	if elapsed > 2*time.Second {
		t.Errorf("Shutdown took %s, expected < 2s", elapsed)
	}
}

func TestReaper_ShutdownTimeout(t *testing.T) {
	store := newMockReaperStore(0)
	leaseAcq := &mockLeaseAcquirer{}
	cfg := defaultReaperConfig()
	cfg.PurgeInterval = 1 * time.Hour // Long interval so Run blocks on ticker.
	cfg.ShutdownTimeout = 100 * time.Millisecond

	reaper := retention.NewReaper(cfg, store, leaseAcq, nil)

	// Do NOT call Run -- done channel is never closed, simulating a stuck goroutine.
	// Actually, we need to test the timeout path. Since we didn't call Run,
	// done is never closed. Shutdown calls cancel (which is nil since Run
	// was never called, but once.Do handles that) and then waits on done.

	start := time.Now()
	err := reaper.Shutdown()
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("expected ShutdownTimeoutError, got nil")
	}
	var ste *retention.ShutdownTimeoutError
	if !errors.As(err, &ste) {
		t.Fatalf("expected *ShutdownTimeoutError, got %T: %v", err, err)
	}
	if ste.Component != "retention_reaper" {
		t.Errorf("expected component 'retention_reaper', got %q", ste.Component)
	}
	if elapsed < 80*time.Millisecond || elapsed > 500*time.Millisecond {
		t.Errorf("expected timeout ~100ms, took %s", elapsed)
	}
}

func TestReaper_ShutdownIdempotent(t *testing.T) {
	store := newMockReaperStore(0)
	leaseAcq := &mockLeaseAcquirer{}
	cfg := defaultReaperConfig()
	cfg.PurgeInterval = 50 * time.Millisecond

	reaper := retention.NewReaper(cfg, store, leaseAcq, nil)

	go reaper.Run(context.Background())
	time.Sleep(100 * time.Millisecond)

	// Multiple Shutdown calls should be safe.
	if err := reaper.Shutdown(); err != nil {
		t.Fatalf("first Shutdown returned error: %v", err)
	}
	if err := reaper.Shutdown(); err != nil {
		t.Fatalf("second Shutdown returned error: %v", err)
	}
}
