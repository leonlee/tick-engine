// Package dag provides DAG dependency resolution for the tick-engine scheduler.
// The DependencyResolver evaluates gate conditions on job completion and
// transitions downstream jobs from pending_deps to queued (or dep_failed).
package dag

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/tickengine/tick-engine/internal/domain"
	"github.com/tickengine/tick-engine/internal/observability"
	"github.com/tickengine/tick-engine/internal/repository"
)

// CompletionHook is called after a job transitions to a terminal state.
// The resolver implements this to evaluate downstream dependencies.
type CompletionHook interface {
	OnJobCompleted(ctx context.Context, jobID, scheduleID, tenantID string, finalState domain.State) error
}

// DependencyStore abstracts the repository operations needed by the resolver.
type DependencyStore interface {
	FindDownstreamEdges(ctx context.Context, upstreamJobID, upstreamScheduleID string) ([]repository.DependencyEdge, error)
	FindEdgesForDownstream(ctx context.Context, downstreamJobID, downstreamScheduleID string) ([]repository.DependencyEdge, error)
	MarkEdgeResolvedInTx(ctx context.Context, tx pgx.Tx, edgeID int64, upstreamStatus string) error
}

// JobStateUpdater abstracts the job state mutation needed by the resolver.
type JobStateUpdater interface {
	// TransitionJobInTx transitions a job from expectedState to newState within a transaction.
	// Uses SELECT ... FOR UPDATE to prevent concurrent resolution races.
	// Returns the job's tenant_id for metric recording and cascade propagation.
	TransitionJobInTx(ctx context.Context, tx pgx.Tx, jobID, scheduleID string, expectedState, newState domain.State) (tenantID string, err error)
	// SetDepMetadataInTx writes upstream failure details to the job's dep_metadata column.
	SetDepMetadataInTx(ctx context.Context, tx pgx.Tx, jobID, scheduleID string, metadata json.RawMessage) error
	// BoostPriorityInTx decreases the job's priority value (lower = higher priority) by boostAmount.
	// Clamps at priority 0 (highest).
	BoostPriorityInTx(ctx context.Context, tx pgx.Tx, jobID, scheduleID string, boostAmount int) error
}

// TxBeginner abstracts transaction creation.
type TxBeginner interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}

// gateResult holds the evaluation result for a downstream job's gates.
type gateResult struct {
	resolved bool
	failed   bool
}

// failedUpstreamStatuses defines which upstream statuses constitute a failure
// for "all"-gated edges.
var failedUpstreamStatuses = map[string]bool{
	"failed":        true,
	"timed_out":     true,
	"dead_lettered": true,
	"dep_failed":    true,
	"cancelled":     true,
	"skipped":       true,
}

// DependencyResolver evaluates gate conditions when upstream jobs complete
// and transitions downstream jobs accordingly.
type DependencyResolver struct {
	depStore        DependencyStore
	jobUpdater      JobStateUpdater
	txPool          TxBeginner
	maxCascadeDepth int
	priorityBoost   int
	logger          *slog.Logger
}

// Compile-time interface check.
var _ CompletionHook = (*DependencyResolver)(nil)

// NewDependencyResolver creates a new DependencyResolver.
func NewDependencyResolver(
	depStore DependencyStore,
	jobUpdater JobStateUpdater,
	txPool TxBeginner,
	maxCascadeDepth int,
	logger *slog.Logger,
) *DependencyResolver {
	if logger == nil {
		logger = slog.Default()
	}
	return &DependencyResolver{
		depStore:        depStore,
		jobUpdater:      jobUpdater,
		txPool:          txPool,
		maxCascadeDepth: maxCascadeDepth,
		priorityBoost:   10, // Modest boost per RESEARCH.md Pitfall 6
		logger:          logger,
	}
}

// ForceResolve transitions a job from pending_deps to queued regardless of gate state.
// Used by admin force-resolve control command.
func (r *DependencyResolver) ForceResolve(ctx context.Context, jobID, scheduleID string) error {
	ctx = observability.WithCorrelation(ctx,
		slog.String("component", "dag_resolver"),
		slog.String("job_id", jobID),
		slog.String("schedule_id", scheduleID),
	)
	logger := observability.LogFromContext(ctx)

	start := time.Now()

	tx, err := r.txPool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	_, err = r.jobUpdater.TransitionJobInTx(ctx, tx, jobID, scheduleID, domain.JobStatePendingDeps, domain.JobStateQueued)
	if err != nil {
		return fmt.Errorf("force resolve: %w", err)
	}

	// Apply priority boost (admin-unblocked jobs were already waiting).
	if err := r.jobUpdater.BoostPriorityInTx(ctx, tx, jobID, scheduleID, r.priorityBoost); err != nil {
		logger.Warn("failed to boost priority on force-resolve", "error", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("force resolve commit: %w", err)
	}

	observability.DepResolutionLatency.Observe(time.Since(start).Seconds())
	observability.DepResolvedTotal.WithLabelValues("force_resolved").Inc()

	logger.Info("force-resolved job")
	return nil
}

// OnJobCompleted implements CompletionHook. It evaluates downstream
// dependencies for the completed upstream job.
func (r *DependencyResolver) OnJobCompleted(ctx context.Context, jobID, scheduleID, tenantID string, finalState domain.State) error {
	ctx = observability.WithCorrelation(ctx,
		slog.String("component", "dag_resolver"),
		slog.String("job_id", jobID),
		slog.String("schedule_id", scheduleID),
		slog.String("tenant_id", tenantID),
	)
	return r.onJobCompletedAtDepth(ctx, jobID, scheduleID, tenantID, finalState, 0)
}

// onJobCompletedAtDepth is the internal implementation that tracks cascade depth.
func (r *DependencyResolver) onJobCompletedAtDepth(ctx context.Context, jobID, scheduleID, tenantID string, finalState domain.State, depth int) error {
	logger := observability.LogFromContext(ctx)

	// Find all downstream edges where this job is upstream.
	edges, err := r.depStore.FindDownstreamEdges(ctx, jobID, scheduleID)
	if err != nil {
		return fmt.Errorf("find downstream edges: %w", err)
	}
	if len(edges) == 0 {
		return nil // No downstream dependents.
	}

	// Group edges by downstream job.
	type downstreamKey struct {
		jobID      string
		scheduleID string
	}
	grouped := make(map[downstreamKey][]repository.DependencyEdge)
	for _, edge := range edges {
		key := downstreamKey{jobID: edge.DownstreamJobID, scheduleID: edge.DownstreamScheduleID}
		grouped[key] = append(grouped[key], edge)
	}

	// Resolve each downstream.
	for key := range grouped {
		if err := r.resolveDownstream(ctx, key.jobID, key.scheduleID, finalState, depth); err != nil {
			logger.Error("failed to resolve downstream",
				"upstream_job_id", jobID,
				"downstream_job_id", key.jobID,
				"error", err,
			)
			// Continue with other downstreams -- best effort.
		}
	}
	return nil
}

// resolveDownstream evaluates gate conditions for a single downstream job
// and transitions it if the gate is satisfied or failed.
func (r *DependencyResolver) resolveDownstream(ctx context.Context, downstreamJobID, downstreamScheduleID string, upstreamFinalState domain.State, depth int) error {
	ctx = observability.WithCorrelation(ctx,
		slog.String("downstream_job_id", downstreamJobID),
		slog.String("downstream_schedule_id", downstreamScheduleID),
	)
	logger := observability.LogFromContext(ctx)

	start := time.Now()

	// Begin a transaction.
	tx, err := r.txPool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Find the specific edge for this upstream->downstream pair and mark it resolved.
	// We need ALL edges for the downstream to evaluate gates.
	allEdges, err := r.depStore.FindEdgesForDownstream(ctx, downstreamJobID, downstreamScheduleID)
	if err != nil {
		return fmt.Errorf("find edges for downstream: %w", err)
	}

	// Mark unresolved edges that match the upstream's final state.
	for _, edge := range allEdges {
		if !edge.Resolved {
			status := mapStateToStatus(upstreamFinalState)
			if err := r.depStore.MarkEdgeResolvedInTx(ctx, tx, edge.ID, status); err != nil {
				return fmt.Errorf("mark edge resolved: %w", err)
			}
			// Update the in-memory edge to reflect the resolution for gate evaluation.
			edge.Resolved = true
			edge.UpstreamStatus = &status
		}
	}

	// Re-fetch edges after marking to get current state.
	allEdges, err = r.depStore.FindEdgesForDownstream(ctx, downstreamJobID, downstreamScheduleID)
	if err != nil {
		return fmt.Errorf("re-fetch edges for downstream: %w", err)
	}

	// Evaluate gate conditions.
	result := evaluateGates(allEdges)

	switch {
	case result.resolved:
		// Gate satisfied: transition pending_deps -> queued.
		tenantID, err := r.jobUpdater.TransitionJobInTx(ctx, tx, downstreamJobID, downstreamScheduleID, domain.JobStatePendingDeps, domain.JobStateQueued)
		if err != nil {
			return fmt.Errorf("transition to queued: %w", err)
		}
		// Apply priority boost.
		if err := r.jobUpdater.BoostPriorityInTx(ctx, tx, downstreamJobID, downstreamScheduleID, r.priorityBoost); err != nil {
			return fmt.Errorf("boost priority: %w", err)
		}
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("commit queued transition: %w", err)
		}
		// Record metrics. PendingDepsGauge Dec is handled centrally by TransitionJobInTx.
		observability.DepResolutionLatency.Observe(time.Since(start).Seconds())
		observability.DepResolvedTotal.WithLabelValues("resolved").Inc()

		logger.Info("downstream job unblocked",
			"tenant_id", tenantID,
		)

	case result.failed:
		// Gate failed: transition pending_deps -> dep_failed.
		metadata := buildDepFailedMetadata(allEdges)
		tenantID, err := r.jobUpdater.TransitionJobInTx(ctx, tx, downstreamJobID, downstreamScheduleID, domain.JobStatePendingDeps, domain.JobStateDepFailed)
		if err != nil {
			return fmt.Errorf("transition to dep_failed: %w", err)
		}
		if err := r.jobUpdater.SetDepMetadataInTx(ctx, tx, downstreamJobID, downstreamScheduleID, metadata); err != nil {
			return fmt.Errorf("set dep metadata: %w", err)
		}
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("commit dep_failed transition: %w", err)
		}
		// Record metrics. PendingDepsGauge Dec is handled centrally by TransitionJobInTx.
		observability.DepResolutionLatency.Observe(time.Since(start).Seconds())
		observability.DepResolvedTotal.WithLabelValues("dep_failed").Inc()

		logger.Warn("downstream job dep_failed",
			"tenant_id", tenantID,
		)

		// Cascade: dep_failed propagates to further downstream jobs.
		if depth+1 < r.maxCascadeDepth {
			if err := r.onJobCompletedAtDepth(ctx, downstreamJobID, downstreamScheduleID, tenantID, domain.JobStateDepFailed, depth+1); err != nil {
				logger.Error("cascade resolution failed",
					"depth", depth+1,
					"error", err,
				)
			}
		} else {
			logger.Error("cascade depth limit exceeded",
				"depth", depth+1,
				"max_cascade_depth", r.maxCascadeDepth,
			)
		}

	default:
		// Still waiting for more upstreams -- commit the edge marking only.
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("commit edge marking: %w", err)
		}
	}

	return nil
}

// evaluateGates evaluates all gate conditions for a downstream job's edges.
// Returns (resolved=true, failed=false) if all gates are satisfied,
// (resolved=false, failed=true) if any gate has failed,
// (resolved=false, failed=false) if still waiting.
func evaluateGates(edges []repository.DependencyEdge) gateResult {
	if len(edges) == 0 {
		return gateResult{resolved: true}
	}

	// Group edges by gate mode.
	type gateGroup struct {
		edges []repository.DependencyEdge
	}
	groups := make(map[string]*gateGroup)
	for _, edge := range edges {
		g, ok := groups[edge.GateMode]
		if !ok {
			g = &gateGroup{}
			groups[edge.GateMode] = g
		}
		g.edges = append(g.edges, edge)
	}

	allSatisfied := true

	// Evaluate "all" gates.
	if g, ok := groups["all"]; ok {
		allResolved := true
		for _, edge := range g.edges {
			if !edge.Resolved {
				allResolved = false
				continue
			}
			status := ""
			if edge.UpstreamStatus != nil {
				status = *edge.UpstreamStatus
			}
			if failedUpstreamStatuses[status] {
				// Immediate failure: one upstream in "all" mode failed.
				return gateResult{failed: true}
			}
			if status != "succeeded" {
				allResolved = false
			}
		}
		if !allResolved {
			allSatisfied = false
		}
	}

	// Evaluate "any" gates.
	if g, ok := groups["any"]; ok {
		anySucceeded := false
		allResolved := true
		allFailed := true
		for _, edge := range g.edges {
			if !edge.Resolved {
				allResolved = false
				allFailed = false
				continue
			}
			status := ""
			if edge.UpstreamStatus != nil {
				status = *edge.UpstreamStatus
			}
			if status == "succeeded" {
				anySucceeded = true
			}
			if !failedUpstreamStatuses[status] && status != "succeeded" {
				allFailed = false
			}
		}
		if anySucceeded {
			// Any-gate satisfied.
		} else if allResolved && allFailed {
			// All upstreams failed -- any-gate failed.
			return gateResult{failed: true}
		} else {
			allSatisfied = false
		}
	}

	// Evaluate "threshold" gates.
	if g, ok := groups["threshold"]; ok {
		succeededCount := 0
		resolvedCount := 0
		totalEdges := len(g.edges)
		thresholdCount := 0
		for _, edge := range g.edges {
			if edge.ThresholdCount != nil {
				thresholdCount = *edge.ThresholdCount
			}
			if edge.Resolved {
				resolvedCount++
				status := ""
				if edge.UpstreamStatus != nil {
					status = *edge.UpstreamStatus
				}
				if status == "succeeded" {
					succeededCount++
				}
			}
		}
		if thresholdCount > 0 && succeededCount >= thresholdCount {
			// Threshold-gate satisfied.
		} else if thresholdCount > 0 && (totalEdges-resolvedCount)+(succeededCount) < thresholdCount {
			// Impossible to meet threshold: not enough remaining edges.
			return gateResult{failed: true}
		} else {
			allSatisfied = false
		}
	}

	if allSatisfied {
		return gateResult{resolved: true}
	}
	return gateResult{}
}

// mapStateToStatus maps a domain.State to the string status stored on edges.
func mapStateToStatus(state domain.State) string {
	switch state {
	case domain.JobStateSucceeded:
		return "succeeded"
	case domain.JobStateFailed:
		return "failed"
	case domain.JobStateDeadLettered:
		return "dead_lettered"
	case domain.JobStateTimedOut:
		return "timed_out"
	case domain.JobStateDepFailed:
		return "dep_failed"
	case domain.JobStateSkipped:
		return "skipped"
	case domain.JobStateCancelled:
		return "cancelled"
	default:
		return string(state)
	}
}

// buildDepFailedMetadata builds JSON metadata describing which upstreams
// caused the downstream to fail.
func buildDepFailedMetadata(edges []repository.DependencyEdge) json.RawMessage {
	type upstreamFailure struct {
		UpstreamJobID      string `json:"upstream_job_id"`
		UpstreamScheduleID string `json:"upstream_schedule_id"`
		Status             string `json:"status"`
		GateMode           string `json:"gate_mode"`
	}
	type depMeta struct {
		FailedUpstreams []upstreamFailure `json:"failed_upstreams"`
	}

	var failures []upstreamFailure
	for _, edge := range edges {
		if edge.Resolved && edge.UpstreamStatus != nil && failedUpstreamStatuses[*edge.UpstreamStatus] {
			failures = append(failures, upstreamFailure{
				UpstreamJobID:      edge.UpstreamJobID,
				UpstreamScheduleID: edge.UpstreamScheduleID,
				Status:             *edge.UpstreamStatus,
				GateMode:           edge.GateMode,
			})
		}
	}

	data, err := json.Marshal(depMeta{FailedUpstreams: failures})
	if err != nil {
		return json.RawMessage(`{"error":"failed to marshal dep metadata"}`)
	}
	return data
}
