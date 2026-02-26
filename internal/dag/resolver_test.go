package dag

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"

	"github.com/tickengine/tick-engine/internal/domain"
	"github.com/tickengine/tick-engine/internal/observability"
	"github.com/tickengine/tick-engine/internal/repository"
)

// --- Mock implementations ---

// mockTx implements pgx.Tx for testing.
type mockTx struct {
	committed  bool
	rolledBack bool
}

func (m *mockTx) Begin(ctx context.Context) (pgx.Tx, error)   { return m, nil }
func (m *mockTx) Commit(ctx context.Context) error             { m.committed = true; return nil }
func (m *mockTx) Rollback(ctx context.Context) error           { m.rolledBack = true; return nil }
func (m *mockTx) CopyFrom(ctx context.Context, tableName pgx.Identifier, columnNames []string, rowSrc pgx.CopyFromSource) (int64, error) {
	return 0, nil
}
func (m *mockTx) SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults { return nil }
func (m *mockTx) LargeObjects() pgx.LargeObjects                               { return pgx.LargeObjects{} }
func (m *mockTx) Prepare(ctx context.Context, name, sql string) (*pgconn.StatementDescription, error) {
	return nil, nil
}
func (m *mockTx) Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error) {
	return pgconn.NewCommandTag("UPDATE 1"), nil
}
func (m *mockTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	return nil, nil
}
func (m *mockTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row { return nil }
func (m *mockTx) Conn() *pgx.Conn                                               { return nil }

// mockTxBeginner implements TxBeginner for testing.
type mockTxBeginner struct{}

func (m *mockTxBeginner) Begin(ctx context.Context) (pgx.Tx, error) {
	return &mockTx{}, nil
}

// mockDepStore implements DependencyStore for testing.
type mockDepStore struct {
	mu                sync.Mutex
	downstreamEdges   map[string][]repository.DependencyEdge // key: "jobID:scheduleID"
	edgesForDownstream map[string][]repository.DependencyEdge // key: "jobID:scheduleID"
	markedEdges       []int64
	markEdgeFn        func(ctx context.Context, tx pgx.Tx, edgeID int64, upstreamStatus string) error
}

func newMockDepStore() *mockDepStore {
	return &mockDepStore{
		downstreamEdges:    make(map[string][]repository.DependencyEdge),
		edgesForDownstream: make(map[string][]repository.DependencyEdge),
	}
}

func (m *mockDepStore) FindDownstreamEdges(ctx context.Context, upstreamJobID, upstreamScheduleID string) ([]repository.DependencyEdge, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := upstreamJobID + ":" + upstreamScheduleID
	return m.downstreamEdges[key], nil
}

func (m *mockDepStore) FindEdgesForDownstream(ctx context.Context, downstreamJobID, downstreamScheduleID string) ([]repository.DependencyEdge, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := downstreamJobID + ":" + downstreamScheduleID
	return m.edgesForDownstream[key], nil
}

func (m *mockDepStore) MarkEdgeResolvedInTx(ctx context.Context, tx pgx.Tx, edgeID int64, upstreamStatus string) error {
	if m.markEdgeFn != nil {
		return m.markEdgeFn(ctx, tx, edgeID, upstreamStatus)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.markedEdges = append(m.markedEdges, edgeID)
	return nil
}

// mockJobUpdater implements JobStateUpdater for testing.
type mockJobUpdater struct {
	mu             sync.Mutex
	transitions    []transitionRecord
	metadataSet    []metadataRecord
	boosts         []boostRecord
	transitionFn   func(ctx context.Context, tx pgx.Tx, jobID, scheduleID string, from, to domain.State) (string, error)
}

type transitionRecord struct {
	jobID      string
	scheduleID string
	from       domain.State
	to         domain.State
}

type metadataRecord struct {
	jobID    string
	metadata json.RawMessage
}

type boostRecord struct {
	jobID       string
	boostAmount int
}

func (m *mockJobUpdater) TransitionJobInTx(ctx context.Context, tx pgx.Tx, jobID, scheduleID string, expectedState, newState domain.State) (string, error) {
	if m.transitionFn != nil {
		return m.transitionFn(ctx, tx, jobID, scheduleID, expectedState, newState)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.transitions = append(m.transitions, transitionRecord{
		jobID:      jobID,
		scheduleID: scheduleID,
		from:       expectedState,
		to:         newState,
	})
	return "test-tenant", nil
}

func (m *mockJobUpdater) SetDepMetadataInTx(ctx context.Context, tx pgx.Tx, jobID, scheduleID string, metadata json.RawMessage) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.metadataSet = append(m.metadataSet, metadataRecord{
		jobID:    jobID,
		metadata: metadata,
	})
	return nil
}

func (m *mockJobUpdater) BoostPriorityInTx(ctx context.Context, tx pgx.Tx, jobID, scheduleID string, boostAmount int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.boosts = append(m.boosts, boostRecord{
		jobID:       jobID,
		boostAmount: boostAmount,
	})
	return nil
}

// --- Helper functions ---

func strPtr(s string) *string { return &s }
func intPtr(i int) *int       { return &i }

func newResolver(depStore DependencyStore, jobUpdater JobStateUpdater) *DependencyResolver {
	return NewDependencyResolver(depStore, jobUpdater, &mockTxBeginner{}, 100, slog.Default())
}

// --- Tests ---

func TestEvaluateGates_AllGate_AllSucceeded(t *testing.T) {
	edges := []repository.DependencyEdge{
		{ID: 1, GateMode: "all", Resolved: true, UpstreamStatus: strPtr("succeeded")},
		{ID: 2, GateMode: "all", Resolved: true, UpstreamStatus: strPtr("succeeded")},
		{ID: 3, GateMode: "all", Resolved: true, UpstreamStatus: strPtr("succeeded")},
	}
	result := evaluateGates(edges)
	if !result.resolved {
		t.Error("expected resolved=true when all upstreams succeeded in 'all' mode")
	}
	if result.failed {
		t.Error("expected failed=false when all upstreams succeeded")
	}
}

func TestEvaluateGates_AllGate_OneUpstreamFailed(t *testing.T) {
	edges := []repository.DependencyEdge{
		{ID: 1, GateMode: "all", Resolved: true, UpstreamStatus: strPtr("succeeded")},
		{ID: 2, GateMode: "all", Resolved: true, UpstreamStatus: strPtr("failed")},
		{ID: 3, GateMode: "all", Resolved: false},
	}
	result := evaluateGates(edges)
	if result.resolved {
		t.Error("expected resolved=false when an upstream failed in 'all' mode")
	}
	if !result.failed {
		t.Error("expected failed=true when an upstream failed in 'all' mode")
	}
}

func TestEvaluateGates_AllGate_PartialCompletion(t *testing.T) {
	edges := []repository.DependencyEdge{
		{ID: 1, GateMode: "all", Resolved: true, UpstreamStatus: strPtr("succeeded")},
		{ID: 2, GateMode: "all", Resolved: false},
		{ID: 3, GateMode: "all", Resolved: false},
	}
	result := evaluateGates(edges)
	if result.resolved {
		t.Error("expected resolved=false when not all upstreams completed")
	}
	if result.failed {
		t.Error("expected failed=false when still waiting for upstreams")
	}
}

func TestEvaluateGates_AnyGate_FirstSucceeds(t *testing.T) {
	edges := []repository.DependencyEdge{
		{ID: 1, GateMode: "any", Resolved: true, UpstreamStatus: strPtr("succeeded")},
		{ID: 2, GateMode: "any", Resolved: false},
		{ID: 3, GateMode: "any", Resolved: false},
	}
	result := evaluateGates(edges)
	if !result.resolved {
		t.Error("expected resolved=true when one upstream succeeded in 'any' mode")
	}
	if result.failed {
		t.Error("expected failed=false when one upstream succeeded")
	}
}

func TestEvaluateGates_AnyGate_AllFailed(t *testing.T) {
	edges := []repository.DependencyEdge{
		{ID: 1, GateMode: "any", Resolved: true, UpstreamStatus: strPtr("failed")},
		{ID: 2, GateMode: "any", Resolved: true, UpstreamStatus: strPtr("timed_out")},
		{ID: 3, GateMode: "any", Resolved: true, UpstreamStatus: strPtr("dead_lettered")},
	}
	result := evaluateGates(edges)
	if result.resolved {
		t.Error("expected resolved=false when all upstreams failed in 'any' mode")
	}
	if !result.failed {
		t.Error("expected failed=true when all upstreams failed in 'any' mode")
	}
}

func TestEvaluateGates_AnyGate_SomeFailSomePending(t *testing.T) {
	edges := []repository.DependencyEdge{
		{ID: 1, GateMode: "any", Resolved: true, UpstreamStatus: strPtr("failed")},
		{ID: 2, GateMode: "any", Resolved: false},
	}
	result := evaluateGates(edges)
	if result.resolved {
		t.Error("expected resolved=false when some pending in 'any' mode")
	}
	if result.failed {
		t.Error("expected failed=false when some upstreams still pending in 'any' mode")
	}
}

func TestEvaluateGates_ThresholdGate_MetThreshold(t *testing.T) {
	edges := []repository.DependencyEdge{
		{ID: 1, GateMode: "threshold", ThresholdCount: intPtr(2), Resolved: true, UpstreamStatus: strPtr("succeeded")},
		{ID: 2, GateMode: "threshold", ThresholdCount: intPtr(2), Resolved: true, UpstreamStatus: strPtr("succeeded")},
		{ID: 3, GateMode: "threshold", ThresholdCount: intPtr(2), Resolved: false},
	}
	result := evaluateGates(edges)
	if !result.resolved {
		t.Error("expected resolved=true when threshold met")
	}
	if result.failed {
		t.Error("expected failed=false when threshold met")
	}
}

func TestEvaluateGates_ThresholdGate_ImpossibleToMeet(t *testing.T) {
	// 3 edges, threshold=3, 2 already failed, 1 pending.
	// Even if remaining succeeds, only 1 success < threshold 3.
	edges := []repository.DependencyEdge{
		{ID: 1, GateMode: "threshold", ThresholdCount: intPtr(3), Resolved: true, UpstreamStatus: strPtr("failed")},
		{ID: 2, GateMode: "threshold", ThresholdCount: intPtr(3), Resolved: true, UpstreamStatus: strPtr("failed")},
		{ID: 3, GateMode: "threshold", ThresholdCount: intPtr(3), Resolved: false},
	}
	result := evaluateGates(edges)
	if result.resolved {
		t.Error("expected resolved=false when impossible to meet threshold")
	}
	if !result.failed {
		t.Error("expected failed=true when impossible to meet threshold")
	}
}

func TestEvaluateGates_ThresholdGate_PartialStillPossible(t *testing.T) {
	// 3 edges, threshold=2, 1 succeeded, 1 failed, 1 pending.
	// If remaining succeeds, 2 successes >= threshold.
	edges := []repository.DependencyEdge{
		{ID: 1, GateMode: "threshold", ThresholdCount: intPtr(2), Resolved: true, UpstreamStatus: strPtr("succeeded")},
		{ID: 2, GateMode: "threshold", ThresholdCount: intPtr(2), Resolved: true, UpstreamStatus: strPtr("failed")},
		{ID: 3, GateMode: "threshold", ThresholdCount: intPtr(2), Resolved: false},
	}
	result := evaluateGates(edges)
	if result.resolved {
		t.Error("expected resolved=false when still possible but not met")
	}
	if result.failed {
		t.Error("expected failed=false when threshold still achievable")
	}
}

func TestEvaluateGates_MixedGates_BothSatisfied(t *testing.T) {
	edges := []repository.DependencyEdge{
		// "all" gate edges
		{ID: 1, GateMode: "all", Resolved: true, UpstreamStatus: strPtr("succeeded")},
		// "any" gate edges
		{ID: 2, GateMode: "any", Resolved: true, UpstreamStatus: strPtr("succeeded")},
		{ID: 3, GateMode: "any", Resolved: false},
	}
	result := evaluateGates(edges)
	if !result.resolved {
		t.Error("expected resolved=true when both all and any gates satisfied")
	}
	if result.failed {
		t.Error("expected failed=false when all gates satisfied")
	}
}

func TestEvaluateGates_EmptyEdges(t *testing.T) {
	result := evaluateGates(nil)
	if !result.resolved {
		t.Error("expected resolved=true for empty edges (no dependencies)")
	}
}

func TestOnJobCompleted_NoDownstreamEdges(t *testing.T) {
	depStore := newMockDepStore()
	jobUpdater := &mockJobUpdater{}
	resolver := newResolver(depStore, jobUpdater)

	err := resolver.OnJobCompleted(context.Background(), "job-1", "sched-1", "tenant-1", domain.JobStateSucceeded)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// No transitions should have happened.
	jobUpdater.mu.Lock()
	defer jobUpdater.mu.Unlock()
	if len(jobUpdater.transitions) != 0 {
		t.Errorf("expected 0 transitions, got %d", len(jobUpdater.transitions))
	}
}

func TestOnJobCompleted_AllGateSucceeded_QueuesDownstream(t *testing.T) {
	depStore := newMockDepStore()
	jobUpdater := &mockJobUpdater{}
	resolver := newResolver(depStore, jobUpdater)

	// Setup: upstream-1 just succeeded, downstream-A depends on upstream-1 and upstream-2 (both "all" mode).
	depStore.downstreamEdges["upstream-1:sched-1"] = []repository.DependencyEdge{
		{ID: 1, DownstreamJobID: "downstream-A", DownstreamScheduleID: "sched-A", UpstreamJobID: "upstream-1", UpstreamScheduleID: "sched-1", GateMode: "all", Resolved: false},
	}
	// All edges for downstream-A: upstream-1 already succeeded, upstream-2 already succeeded.
	depStore.edgesForDownstream["downstream-A:sched-A"] = []repository.DependencyEdge{
		{ID: 1, DownstreamJobID: "downstream-A", DownstreamScheduleID: "sched-A", UpstreamJobID: "upstream-1", UpstreamScheduleID: "sched-1", GateMode: "all", Resolved: true, UpstreamStatus: strPtr("succeeded")},
		{ID: 2, DownstreamJobID: "downstream-A", DownstreamScheduleID: "sched-A", UpstreamJobID: "upstream-2", UpstreamScheduleID: "sched-2", GateMode: "all", Resolved: true, UpstreamStatus: strPtr("succeeded")},
	}

	err := resolver.OnJobCompleted(context.Background(), "upstream-1", "sched-1", "tenant-1", domain.JobStateSucceeded)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Verify downstream was transitioned to queued.
	jobUpdater.mu.Lock()
	defer jobUpdater.mu.Unlock()
	if len(jobUpdater.transitions) != 1 {
		t.Fatalf("expected 1 transition, got %d", len(jobUpdater.transitions))
	}
	tr := jobUpdater.transitions[0]
	if tr.jobID != "downstream-A" {
		t.Errorf("expected downstream-A, got %s", tr.jobID)
	}
	if tr.from != domain.JobStatePendingDeps || tr.to != domain.JobStateQueued {
		t.Errorf("expected pending_deps->queued, got %s->%s", tr.from, tr.to)
	}

	// Verify priority boost was applied.
	if len(jobUpdater.boosts) != 1 {
		t.Fatalf("expected 1 priority boost, got %d", len(jobUpdater.boosts))
	}
	if jobUpdater.boosts[0].boostAmount != 10 {
		t.Errorf("expected boost amount 10, got %d", jobUpdater.boosts[0].boostAmount)
	}
}

func TestOnJobCompleted_AllGateFailed_DepFailedWithMetadata(t *testing.T) {
	depStore := newMockDepStore()
	jobUpdater := &mockJobUpdater{}
	resolver := newResolver(depStore, jobUpdater)

	// upstream-1 failed, downstream-A depends on upstream-1 in "all" mode.
	depStore.downstreamEdges["upstream-1:sched-1"] = []repository.DependencyEdge{
		{ID: 1, DownstreamJobID: "downstream-A", DownstreamScheduleID: "sched-A", UpstreamJobID: "upstream-1", UpstreamScheduleID: "sched-1", GateMode: "all", Resolved: false},
	}
	depStore.edgesForDownstream["downstream-A:sched-A"] = []repository.DependencyEdge{
		{ID: 1, DownstreamJobID: "downstream-A", DownstreamScheduleID: "sched-A", UpstreamJobID: "upstream-1", UpstreamScheduleID: "sched-1", GateMode: "all", Resolved: true, UpstreamStatus: strPtr("failed")},
	}

	// No downstream for the dep_failed cascade.
	depStore.downstreamEdges["downstream-A:sched-A"] = nil

	err := resolver.OnJobCompleted(context.Background(), "upstream-1", "sched-1", "tenant-1", domain.JobStateFailed)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Verify downstream was transitioned to dep_failed.
	jobUpdater.mu.Lock()
	defer jobUpdater.mu.Unlock()
	if len(jobUpdater.transitions) != 1 {
		t.Fatalf("expected 1 transition, got %d", len(jobUpdater.transitions))
	}
	tr := jobUpdater.transitions[0]
	if tr.from != domain.JobStatePendingDeps || tr.to != domain.JobStateDepFailed {
		t.Errorf("expected pending_deps->dep_failed, got %s->%s", tr.from, tr.to)
	}

	// Verify dep_metadata was set.
	if len(jobUpdater.metadataSet) != 1 {
		t.Fatalf("expected 1 metadata set, got %d", len(jobUpdater.metadataSet))
	}
	var meta struct {
		FailedUpstreams []struct {
			UpstreamJobID string `json:"upstream_job_id"`
			Status        string `json:"status"`
		} `json:"failed_upstreams"`
	}
	if err := json.Unmarshal(jobUpdater.metadataSet[0].metadata, &meta); err != nil {
		t.Fatalf("failed to unmarshal metadata: %v", err)
	}
	if len(meta.FailedUpstreams) != 1 {
		t.Fatalf("expected 1 failed upstream, got %d", len(meta.FailedUpstreams))
	}
	if meta.FailedUpstreams[0].Status != "failed" {
		t.Errorf("expected status 'failed', got %q", meta.FailedUpstreams[0].Status)
	}
}

func TestOnJobCompleted_CascadeDepFailed(t *testing.T) {
	depStore := newMockDepStore()
	jobUpdater := &mockJobUpdater{}
	resolver := newResolver(depStore, jobUpdater)

	// Chain: upstream-1 -> downstream-A -> grandchild-B.
	// upstream-1 failed in "all" mode.
	depStore.downstreamEdges["upstream-1:sched-1"] = []repository.DependencyEdge{
		{ID: 1, DownstreamJobID: "downstream-A", DownstreamScheduleID: "sched-A", UpstreamJobID: "upstream-1", UpstreamScheduleID: "sched-1", GateMode: "all"},
	}
	depStore.edgesForDownstream["downstream-A:sched-A"] = []repository.DependencyEdge{
		{ID: 1, DownstreamJobID: "downstream-A", DownstreamScheduleID: "sched-A", UpstreamJobID: "upstream-1", UpstreamScheduleID: "sched-1", GateMode: "all", Resolved: true, UpstreamStatus: strPtr("failed")},
	}

	// downstream-A -> grandchild-B.
	depStore.downstreamEdges["downstream-A:sched-A"] = []repository.DependencyEdge{
		{ID: 3, DownstreamJobID: "grandchild-B", DownstreamScheduleID: "sched-B", UpstreamJobID: "downstream-A", UpstreamScheduleID: "sched-A", GateMode: "all"},
	}
	depStore.edgesForDownstream["grandchild-B:sched-B"] = []repository.DependencyEdge{
		{ID: 3, DownstreamJobID: "grandchild-B", DownstreamScheduleID: "sched-B", UpstreamJobID: "downstream-A", UpstreamScheduleID: "sched-A", GateMode: "all", Resolved: true, UpstreamStatus: strPtr("dep_failed")},
	}

	// No further downstreams.
	depStore.downstreamEdges["grandchild-B:sched-B"] = nil

	err := resolver.OnJobCompleted(context.Background(), "upstream-1", "sched-1", "tenant-1", domain.JobStateFailed)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Verify both downstream-A and grandchild-B were transitioned to dep_failed.
	jobUpdater.mu.Lock()
	defer jobUpdater.mu.Unlock()
	if len(jobUpdater.transitions) != 2 {
		t.Fatalf("expected 2 transitions (cascade), got %d", len(jobUpdater.transitions))
	}

	// First: downstream-A pending_deps -> dep_failed.
	if jobUpdater.transitions[0].jobID != "downstream-A" || jobUpdater.transitions[0].to != domain.JobStateDepFailed {
		t.Errorf("expected downstream-A -> dep_failed, got %s -> %s", jobUpdater.transitions[0].jobID, jobUpdater.transitions[0].to)
	}
	// Second: grandchild-B pending_deps -> dep_failed.
	if jobUpdater.transitions[1].jobID != "grandchild-B" || jobUpdater.transitions[1].to != domain.JobStateDepFailed {
		t.Errorf("expected grandchild-B -> dep_failed, got %s -> %s", jobUpdater.transitions[1].jobID, jobUpdater.transitions[1].to)
	}
}

func TestOnJobCompleted_CascadeDepthLimit(t *testing.T) {
	depStore := newMockDepStore()
	jobUpdater := &mockJobUpdater{}
	// Set maxCascadeDepth to 2.
	resolver := NewDependencyResolver(depStore, jobUpdater, &mockTxBeginner{}, 2, slog.Default())

	// Chain: upstream -> down1 -> down2 -> down3 (should be stopped at depth 2).
	depStore.downstreamEdges["upstream:sched"] = []repository.DependencyEdge{
		{ID: 1, DownstreamJobID: "down1", DownstreamScheduleID: "s1", UpstreamJobID: "upstream", UpstreamScheduleID: "sched", GateMode: "all"},
	}
	depStore.edgesForDownstream["down1:s1"] = []repository.DependencyEdge{
		{ID: 1, DownstreamJobID: "down1", DownstreamScheduleID: "s1", UpstreamJobID: "upstream", UpstreamScheduleID: "sched", GateMode: "all", Resolved: true, UpstreamStatus: strPtr("failed")},
	}

	depStore.downstreamEdges["down1:s1"] = []repository.DependencyEdge{
		{ID: 2, DownstreamJobID: "down2", DownstreamScheduleID: "s2", UpstreamJobID: "down1", UpstreamScheduleID: "s1", GateMode: "all"},
	}
	depStore.edgesForDownstream["down2:s2"] = []repository.DependencyEdge{
		{ID: 2, DownstreamJobID: "down2", DownstreamScheduleID: "s2", UpstreamJobID: "down1", UpstreamScheduleID: "s1", GateMode: "all", Resolved: true, UpstreamStatus: strPtr("dep_failed")},
	}

	depStore.downstreamEdges["down2:s2"] = []repository.DependencyEdge{
		{ID: 3, DownstreamJobID: "down3", DownstreamScheduleID: "s3", UpstreamJobID: "down2", UpstreamScheduleID: "s2", GateMode: "all"},
	}
	depStore.edgesForDownstream["down3:s3"] = []repository.DependencyEdge{
		{ID: 3, DownstreamJobID: "down3", DownstreamScheduleID: "s3", UpstreamJobID: "down2", UpstreamScheduleID: "s2", GateMode: "all", Resolved: true, UpstreamStatus: strPtr("dep_failed")},
	}
	depStore.downstreamEdges["down3:s3"] = nil

	err := resolver.OnJobCompleted(context.Background(), "upstream", "sched", "tenant-1", domain.JobStateFailed)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// With maxCascadeDepth=2: depth 0 (down1), depth 1 (down2), depth 2 (down3 should be stopped).
	// down1 and down2 should transition; down3 should NOT.
	jobUpdater.mu.Lock()
	defer jobUpdater.mu.Unlock()
	if len(jobUpdater.transitions) != 2 {
		t.Fatalf("expected 2 transitions (depth limit), got %d", len(jobUpdater.transitions))
	}
	if jobUpdater.transitions[0].jobID != "down1" {
		t.Errorf("expected first transition for down1, got %s", jobUpdater.transitions[0].jobID)
	}
	if jobUpdater.transitions[1].jobID != "down2" {
		t.Errorf("expected second transition for down2, got %s", jobUpdater.transitions[1].jobID)
	}
}

func TestOnJobCompleted_PriorityBoostApplied(t *testing.T) {
	depStore := newMockDepStore()
	jobUpdater := &mockJobUpdater{}
	resolver := newResolver(depStore, jobUpdater)

	depStore.downstreamEdges["up:s"] = []repository.DependencyEdge{
		{ID: 1, DownstreamJobID: "down", DownstreamScheduleID: "ds", UpstreamJobID: "up", UpstreamScheduleID: "s", GateMode: "all"},
	}
	depStore.edgesForDownstream["down:ds"] = []repository.DependencyEdge{
		{ID: 1, DownstreamJobID: "down", DownstreamScheduleID: "ds", UpstreamJobID: "up", UpstreamScheduleID: "s", GateMode: "all", Resolved: true, UpstreamStatus: strPtr("succeeded")},
	}

	err := resolver.OnJobCompleted(context.Background(), "up", "s", "t", domain.JobStateSucceeded)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	jobUpdater.mu.Lock()
	defer jobUpdater.mu.Unlock()
	if len(jobUpdater.boosts) != 1 {
		t.Fatalf("expected 1 boost, got %d", len(jobUpdater.boosts))
	}
	if jobUpdater.boosts[0].jobID != "down" {
		t.Errorf("expected boost for 'down', got %s", jobUpdater.boosts[0].jobID)
	}
	if jobUpdater.boosts[0].boostAmount != 10 {
		t.Errorf("expected boost amount 10, got %d", jobUpdater.boosts[0].boostAmount)
	}
}

func TestMapStateToStatus(t *testing.T) {
	tests := []struct {
		state  domain.State
		expect string
	}{
		{domain.JobStateSucceeded, "succeeded"},
		{domain.JobStateFailed, "failed"},
		{domain.JobStateDeadLettered, "dead_lettered"},
		{domain.JobStateTimedOut, "timed_out"},
		{domain.JobStateDepFailed, "dep_failed"},
		{domain.JobStateSkipped, "skipped"},
		{domain.JobStateCancelled, "cancelled"},
	}
	for _, tt := range tests {
		t.Run(string(tt.state), func(t *testing.T) {
			got := mapStateToStatus(tt.state)
			if got != tt.expect {
				t.Errorf("mapStateToStatus(%s) = %q, want %q", tt.state, got, tt.expect)
			}
		})
	}
}

func TestEvaluateGates_AllFailedStatuses(t *testing.T) {
	// Verify all failure statuses trigger immediate failure in "all" mode.
	failStatuses := []string{"failed", "timed_out", "dead_lettered", "dep_failed", "cancelled", "skipped"}
	for _, status := range failStatuses {
		t.Run(status, func(t *testing.T) {
			edges := []repository.DependencyEdge{
				{ID: 1, GateMode: "all", Resolved: true, UpstreamStatus: strPtr(status)},
			}
			result := evaluateGates(edges)
			if !result.failed {
				t.Errorf("expected failed=true for status %q in 'all' mode", status)
			}
		})
	}
}

func TestBuildDepFailedMetadata(t *testing.T) {
	edges := []repository.DependencyEdge{
		{ID: 1, UpstreamJobID: "up-1", UpstreamScheduleID: "s-1", GateMode: "all", Resolved: true, UpstreamStatus: strPtr("failed")},
		{ID: 2, UpstreamJobID: "up-2", UpstreamScheduleID: "s-2", GateMode: "all", Resolved: true, UpstreamStatus: strPtr("succeeded")},
		{ID: 3, UpstreamJobID: "up-3", UpstreamScheduleID: "s-3", GateMode: "any", Resolved: true, UpstreamStatus: strPtr("timed_out")},
	}
	metadata := buildDepFailedMetadata(edges)

	var meta struct {
		FailedUpstreams []struct {
			UpstreamJobID string `json:"upstream_job_id"`
			Status        string `json:"status"`
			GateMode      string `json:"gate_mode"`
		} `json:"failed_upstreams"`
	}
	if err := json.Unmarshal(metadata, &meta); err != nil {
		t.Fatalf("failed to unmarshal: %v", err)
	}
	// Should include up-1 (failed) and up-3 (timed_out), not up-2 (succeeded).
	if len(meta.FailedUpstreams) != 2 {
		t.Fatalf("expected 2 failed upstreams, got %d", len(meta.FailedUpstreams))
	}
}

func TestNewDependencyResolver_DefaultPriorityBoost(t *testing.T) {
	resolver := NewDependencyResolver(newMockDepStore(), &mockJobUpdater{}, &mockTxBeginner{}, 100, nil)
	if resolver.priorityBoost != 10 {
		t.Errorf("expected priorityBoost=10, got %d", resolver.priorityBoost)
	}
	if resolver.maxCascadeDepth != 100 {
		t.Errorf("expected maxCascadeDepth=100, got %d", resolver.maxCascadeDepth)
	}
}

func TestForceResolveMetrics(t *testing.T) {
	depStore := newMockDepStore()
	jobUpdater := &mockJobUpdater{}
	resolver := newResolver(depStore, jobUpdater)

	beforeResolved := testutil.ToFloat64(observability.DepResolvedTotal.WithLabelValues("force_resolved"))
	beforeLatencyCount := histogramSampleCount(t, observability.DepResolutionLatency)

	err := resolver.ForceResolve(context.Background(), "job-fr-1", "sched-fr-1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	afterResolved := testutil.ToFloat64(observability.DepResolvedTotal.WithLabelValues("force_resolved"))
	if delta := afterResolved - beforeResolved; delta != 1 {
		t.Errorf("DepResolvedTotal('force_resolved') delta = %v, want 1", delta)
	}

	afterLatencyCount := histogramSampleCount(t, observability.DepResolutionLatency)
	if afterLatencyCount <= beforeLatencyCount {
		t.Errorf("DepResolutionLatency sample count did not increase: before=%d after=%d", beforeLatencyCount, afterLatencyCount)
	}

	// Verify the transition was recorded.
	jobUpdater.mu.Lock()
	defer jobUpdater.mu.Unlock()
	if len(jobUpdater.transitions) != 1 {
		t.Fatalf("expected 1 transition, got %d", len(jobUpdater.transitions))
	}
	tr := jobUpdater.transitions[0]
	if tr.from != domain.JobStatePendingDeps || tr.to != domain.JobStateQueued {
		t.Errorf("expected pending_deps->queued, got %s->%s", tr.from, tr.to)
	}
}

// histogramSampleCount returns the current sample count of a Histogram.
func histogramSampleCount(t *testing.T, h prometheus.Histogram) uint64 {
	t.Helper()
	ch := make(chan prometheus.Metric, 1)
	h.Collect(ch)
	m := <-ch
	d := &dto.Metric{}
	if err := m.Write(d); err != nil {
		t.Fatalf("write metric: %v", err)
	}
	if d.Histogram == nil {
		t.Fatal("expected histogram metric")
	}
	return d.Histogram.GetSampleCount()
}

// Compile-time interface checks.
var (
	_ CompletionHook  = (*DependencyResolver)(nil)
	_ DependencyStore = (*mockDepStore)(nil)
	_ JobStateUpdater = (*mockJobUpdater)(nil)
	_ TxBeginner      = (*mockTxBeginner)(nil)
	_ pgx.Tx          = (*mockTx)(nil)
	_ = fmt.Sprintf   // Ensure fmt is used.
)
