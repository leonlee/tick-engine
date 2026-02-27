# Phase 9: DAG Runtime Resolution - Research

**Researched:** 2026-02-25
**Domain:** DAG dependency resolution, state machine extensions, background sweep goroutines
**Confidence:** HIGH

<user_constraints>
## User Constraints (from CONTEXT.md)

### Locked Decisions
- Gate mode (all/any/threshold) is defined per-dependency-edge, not per-job
- Default gate mode is "all" if not explicitly specified on an edge
- Threshold mode uses explicit count (e.g., threshold:3), not percentages
- Gate configuration is validated at DAG/workflow submission time -- reject invalid configs early (e.g., threshold:5 when only 3 upstreams)
- In "all" gate mode: immediate dep_failed as soon as one upstream fails (no point waiting)
- dep_failed cascades to further downstream jobs in the chain
- In "any" gate mode: keep waiting as long as any upstream is still running -- only dep_fail when ALL upstreams have failed
- Upstream failure details (which upstream failed and why) are attached to the dep_failed downstream job's metadata
- Timeouts are per-job with a global default of 30 minutes
- Individual jobs can override the default timeout
- Timeout detection uses a periodic sweep (background goroutine scanning pending_deps jobs) rather than per-job timers
- Sweep interval: 10 seconds
- `dep_failed` is a terminal state -- to retry, resubmit the workflow or the failed upstream
- Force-resolve available via control plane API -- admin can manually unblock a job from pending_deps to queued
- Jobs transitioning from pending_deps to queued get a priority boost (they've already been waiting)
- `pending_deps` state is fully visible in job status queries and metrics (count of pending_deps jobs, which upstreams they're waiting on)

### Claude's Discretion
- Internal data structures for tracking dependency state
- Resolution algorithm implementation details
- How force-resolve integrates with existing Phase 8 control plane endpoints
- Sweep goroutine lifecycle management

### Deferred Ideas (OUT OF SCOPE)
None -- discussion stayed within phase scope
</user_constraints>

<phase_requirements>
## Phase Requirements

| ID | Description | Research Support |
|----|-------------|-----------------|
| DAG-01 | Jobs with upstream dependencies enter `pending_deps` state and transition to `queued` when all upstreams succeed | New job states (`pending_deps`, `dep_failed`), FSM transitions, dependency edge table with gate config, completion hook in dispatcher that checks downstream deps |
| DAG-02 | "Any" resolution mode unblocks downstream when first upstream completes successfully | Per-edge gate mode column, resolver logic that evaluates edges grouped by downstream job ID, "any" short-circuits on first success |
| DAG-03 | "Threshold" resolution mode unblocks downstream when N-of-M upstreams complete | Threshold count stored per-edge, resolver counts succeeded upstreams vs threshold, validation rejects threshold > upstream count |
| DAG-04 | Jobs stuck in `pending_deps` beyond configurable timeout transition to `dep_failed` | Background sweep goroutine (10s interval), per-job dep_timeout column with 30min default, sweep queries `pending_deps` jobs past deadline |
</phase_requirements>

## Summary

Phase 9 adds DAG runtime dependency resolution to the tick-engine scheduler. Jobs with upstream dependencies are held in a `pending_deps` state and transition to `queued` only when their gate conditions are satisfied (all upstreams succeed, any upstream succeeds, or N-of-M upstreams succeed). This builds on the existing dispatch completion path from Phase 8, where `handleSuccess` and `handleResult` are the natural hook points for propagating upstream completion to downstream dependents.

The core implementation requires: (1) two new job states (`pending_deps`, `dep_failed`) added to the domain FSM and DB, (2) a `job_dependencies` table storing per-edge gate configuration, (3) a `DependencyResolver` service that evaluates gate conditions when an upstream job completes, (4) a background sweep goroutine for timeout detection, and (5) control plane extensions for force-resolve. The existing `service/dag.go` already provides cycle detection for DAG validation at submission time -- this phase adds the runtime resolution that executes after jobs are created.

**Primary recommendation:** Implement a `DependencyResolver` as a new service in `internal/dag/` that subscribes to job completion events via a callback interface. The resolver evaluates per-edge gate conditions against the current state of all upstream jobs for a downstream, and transitions the downstream from `pending_deps` to `queued` (or `dep_failed`) atomically within the same transaction as the upstream's state change.

## Standard Stack

### Core
| Component | Source | Purpose | Why Standard |
|-----------|--------|---------|--------------|
| Go standard library | stdlib | Background goroutines, context, sync | Already used throughout codebase |
| pgx/v5 | go.mod | Transactional DB queries for atomic resolution | Already the project's DB driver |
| prometheus/client_golang v1.21.1 | go.mod | Metrics for pending_deps count, resolution latency | Already registered and used |

### Supporting
| Component | Source | Purpose | When to Use |
|-----------|--------|---------|-------------|
| domain.ValidateTransition | internal/domain | FSM enforcement for new states | All state transitions |
| observability package | internal/observability | Structured logging + metrics | All new components |
| control package | internal/control | Force-resolve endpoint | Admin unblock API |

### Alternatives Considered
| Instead of | Could Use | Tradeoff |
|------------|-----------|----------|
| Callback-based completion hook | Event bus / channel | Callback is simpler, matches existing `ResultHandler` pattern. No need for event bus complexity since resolution is synchronous within the completion transaction |
| In-memory dependency graph | DB-only resolution | In-memory graph would be faster but requires complex consistency with DB. DB-only queries are simpler, correct by construction, and acceptable latency for dependency resolution (not on hot tick path) |
| Per-job timer for dep timeout | Background sweep | User locked decision: sweep at 10s interval. Simpler, fewer goroutines, matches existing RecoveryScanner pattern |

## Architecture Patterns

### Recommended Project Structure
```
internal/
  dag/
    resolver.go          # DependencyResolver: evaluates gate conditions, transitions jobs
    resolver_test.go     # Unit tests with mock stores
    sweep.go             # DepTimeoutSweep: background goroutine for pending_deps timeout
    sweep_test.go        # Sweep tests
  domain/
    job.go               # +pending_deps, +dep_failed states, +FSM transitions
  repository/
    job_dependency.go    # JobDependencyRepository: CRUD for job_dependencies table
  config/
    config.go            # +DAGConfig section
  observability/
    metrics.go           # +dag-specific metrics
  control/
    service.go           # +force-resolve action
```

### Pattern 1: Completion Hook via Callback Interface
**What:** When a job succeeds (or fails), the dispatcher calls a `CompletionHook` that triggers dependency resolution for downstream jobs.
**When to use:** Every job completion that might have downstream dependents.
**Why:** The dispatcher already has `handleSuccess` and `processResult` methods. Adding a hook avoids modifying the dispatcher's core logic. The `wsResultHandler` in main.go also needs the hook for WebSocket-based results.
```go
// CompletionHook is called after a job transitions to a terminal state.
// Implementations should be safe for concurrent use.
type CompletionHook interface {
    OnJobCompleted(ctx context.Context, jobID, scheduleID string, finalState domain.State) error
}
```
The dispatcher's `handleSuccess` and `handleDeadLetter`/`handleRetry` paths call `OnJobCompleted` after committing the job's terminal state. The resolver then:
1. Queries `job_dependencies` WHERE `upstream_job_id = completedJobID`
2. For each downstream, evaluates the gate condition
3. If gate satisfied, transitions downstream from `pending_deps` to `queued`
4. If gate failed (e.g., "all" mode and upstream failed), transitions to `dep_failed`

### Pattern 2: Per-Edge Gate Configuration in DB
**What:** Each dependency edge stores its gate mode and threshold, not the downstream job.
**When to use:** At job creation time (materializer or workflow submission) and at resolution time.
**Why:** User locked decision. Allows a single downstream to have different gate requirements for different upstreams (e.g., upstream A must succeed via "all", upstream B just needs to finish via "any"). In practice, most workflows will have uniform edges, but the per-edge model is more flexible.
```sql
CREATE TABLE job_dependencies (
    id               BIGSERIAL PRIMARY KEY,
    downstream_job_id TEXT NOT NULL,
    downstream_schedule_id TEXT NOT NULL,
    upstream_job_id   TEXT NOT NULL,
    upstream_schedule_id TEXT NOT NULL,
    gate_mode         TEXT NOT NULL DEFAULT 'all',  -- all, any, threshold
    threshold_count   INT,                          -- only for gate_mode='threshold'
    resolved          BOOLEAN NOT NULL DEFAULT FALSE,
    upstream_status   TEXT,  -- succeeded, failed, timed_out, dep_failed
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    FOREIGN KEY (downstream_job_id, downstream_schedule_id) REFERENCES jobs(job_id, schedule_id),
    FOREIGN KEY (upstream_job_id, upstream_schedule_id) REFERENCES jobs(job_id, schedule_id)
);
```

### Pattern 3: Atomic Resolution Within Transaction
**What:** Gate evaluation and downstream state transition happen in the same transaction as the upstream's completion hook.
**When to use:** Every time the resolver is invoked.
**Why:** Prevents race conditions where two upstreams complete simultaneously and both try to resolve the same downstream. Using `FOR UPDATE` on the downstream job row serializes concurrent resolution attempts.
```go
func (r *DependencyResolver) resolveDownstream(ctx context.Context, tx pgx.Tx, downstreamJobID, downstreamScheduleID string) error {
    // Lock the downstream job row to prevent concurrent resolution.
    // SELECT ... FOR UPDATE on the downstream job.
    // Query all edges for this downstream.
    // Evaluate gate conditions.
    // If satisfied -> transition pending_deps -> queued
    // If failed -> transition pending_deps -> dep_failed
    // If still waiting -> no-op
}
```

### Pattern 4: Background Sweep for Dependency Timeout
**What:** A goroutine runs every 10 seconds, queries `pending_deps` jobs past their timeout deadline, and transitions them to `dep_failed`.
**When to use:** Continuously while the scheduler is running.
**Why:** User locked decision (sweep vs per-job timers). Matches the existing `RecoveryScanner.RunPeriodic` pattern.
```go
func (s *DepTimeoutSweep) Run(ctx context.Context) {
    ticker := time.NewTicker(10 * time.Second)
    defer ticker.Stop()
    for {
        select {
        case <-ctx.Done():
            return
        case <-ticker.C:
            s.sweep(ctx)
        }
    }
}
```

### Pattern 5: Failure Cascading
**What:** When a job transitions to `dep_failed`, the resolver also checks if that job has downstream dependents and cascades the failure.
**When to use:** After any `dep_failed` transition.
**Why:** User locked decision: "dep_failed cascades to further downstream jobs in the chain." This is recursive but bounded by the DAG depth (which is finite due to cycle detection at submission time).

### Anti-Patterns to Avoid
- **Polling from the downstream job's perspective:** Do NOT have each `pending_deps` job poll its upstreams. Resolution must be push-based (triggered by upstream completion). The only polling is the timeout sweep.
- **In-memory dependency graph:** Do NOT maintain an in-memory mirror of the dependency graph. DB is source of truth. The completion hook queries DB each time. This avoids cache invalidation complexity.
- **Modifying dispatcher core logic:** Do NOT add DAG-awareness directly into `dispatch/dispatcher.go`. Use a hook/callback pattern to keep the dispatcher focused on execution. The resolver is a separate service.
- **Blocking the dispatch hot path:** The dependency resolution query runs AFTER the upstream job's completion transaction commits. It should not be in the critical path of the tick/dispatch loop.

## Don't Hand-Roll

| Problem | Don't Build | Use Instead | Why |
|---------|-------------|-------------|-----|
| Cycle detection | Custom graph traversal | Existing `service.DetectCycle` | Already implemented and tested in `service/dag.go` |
| State machine enforcement | Manual if/else chains | `domain.ValidateTransition` with extended `JobTransitions` map | Consistent with all other state transitions in the project |
| Background periodic work | Custom goroutine management | Follow `RecoveryScanner.RunPeriodic` pattern | Established pattern with context cancellation and jitter |
| Metrics registration | Ad-hoc Prometheus calls | `observability.RegisterMetrics` with `AllowedLabels` enforcement | Prevents cardinality explosion, consistent registration |
| Transaction management | Manual tx.Begin/Commit/Rollback | Follow existing `handleSuccess` pattern with defer rollback | Consistent error handling, no leaked transactions |

**Key insight:** This phase is fundamentally about state machine extensions and event-driven resolution. Every building block (FSM, transactions, background sweeps, metrics, control plane) already exists in the codebase. The DAG resolver is a new service that composes existing patterns.

## Common Pitfalls

### Pitfall 1: Race Condition in Concurrent Resolution
**What goes wrong:** Two upstream jobs complete simultaneously. Both query the downstream's edges, both see the gate is now satisfied, both try to transition `pending_deps -> queued`. One succeeds, the other gets a state conflict.
**Why it happens:** Without row-level locking, concurrent resolution attempts create a TOCTOU race.
**How to avoid:** Use `SELECT ... FOR UPDATE` on the downstream job row within the resolution transaction. This serializes concurrent resolution attempts. The second transaction will wait for the first to commit, then re-evaluate the gate condition.
**Warning signs:** Sporadic "invalid transition" errors in logs for `pending_deps` jobs.

### Pitfall 2: Infinite Cascade Loop
**What goes wrong:** Failure cascading triggers recursive resolution. If the cascade logic has a bug, it could loop.
**Why it happens:** A dep_failed job's downstream also gets dep_failed, which triggers cascade for ITS downstream, etc.
**How to avoid:** The cascade is bounded by DAG depth (cycles are prevented at submission time). Add a maximum cascade depth (e.g., 100) as a safety net. Log and break if exceeded.
**Warning signs:** High CPU in the resolution path, unusually deep cascade chains in logs.

### Pitfall 3: Heavyweight Resolution in Completion Transaction
**What goes wrong:** The resolver does too much work inside the upstream's completion transaction, causing lock contention and slow commits.
**Why it happens:** Querying all downstream edges, evaluating gates, and transitioning jobs within a single large transaction.
**How to avoid:** Keep resolution targeted: the completion hook identifies which downstream jobs need evaluation, then resolves each one individually. Use separate transactions for each downstream to minimize lock scope. Alternatively, resolve asynchronously by sending to a channel, but this trades consistency for throughput (not recommended for correctness-first design).
**Warning signs:** Increased p99 latency on job completion, lock wait timeout errors.

### Pitfall 4: Missing Completion Events for Non-Standard Terminal States
**What goes wrong:** Jobs that reach terminal states through non-standard paths (timeout, dead_letter, skipped) don't trigger the completion hook, leaving downstream jobs stuck in `pending_deps` forever.
**Why it happens:** The hook is only added to `handleSuccess` but not to `handleDeadLetter`, timeout paths, or the WS result handler.
**How to avoid:** The `CompletionHook` must be called for ALL terminal state transitions: succeeded, failed (with dead-letter), timed_out, dead_lettered, skipped, dep_failed. Audit every path that transitions a job to a terminal state.
**Warning signs:** `pending_deps` jobs that never resolve despite all upstreams being in terminal states.

### Pitfall 5: Sweep Goroutine Interfering with Resolution
**What goes wrong:** The timeout sweep transitions a `pending_deps` job to `dep_failed` at the exact moment the resolver is transitioning it to `queued` (because the last upstream just completed).
**Why it happens:** The sweep and resolver operate concurrently on the same job row.
**How to avoid:** Both paths use `SELECT ... FOR UPDATE` on the job row. The sweep's WHERE clause should include `AND updated_at < (NOW() - timeout)` with a small buffer, and the sweep should re-check the state after acquiring the lock (double-check pattern).
**Warning signs:** Jobs that should have resolved successfully ending up in `dep_failed`.

### Pitfall 6: Priority Boost Causing Starvation
**What goes wrong:** Jobs transitioning from `pending_deps` to `queued` get a priority boost that causes them to always preempt normal queued jobs.
**Why it happens:** The boost value is too aggressive (e.g., always highest priority).
**How to avoid:** Use a modest boost (e.g., priority -= 10, clamped to minimum 0). The boost ensures DAG-dependent jobs don't starve after waiting, but shouldn't completely override the priority system.
**Warning signs:** Non-DAG jobs experiencing increased latency.

## Code Examples

### Example 1: New Job States and FSM Transitions
```go
// domain/job.go additions
const (
    JobStatePendingDeps State = "pending_deps"
    JobStateDepFailed   State = "dep_failed"
)

// Extended JobTransitions
var JobTransitions = map[State][]State{
    JobStateQueued:      {JobStateRunning, JobStateCancelled, JobStatePaused, JobStateSkipped},
    JobStateRunning:     {JobStateSucceeded, JobStateFailed, JobStateTimedOut, JobStateCancelled},
    JobStatePaused:      {JobStateQueued, JobStateCancelled},
    JobStateFailed:      {JobStateQueued, JobStateDeadLettered},
    JobStatePendingDeps: {JobStateQueued, JobStateDepFailed, JobStateCancelled},
    // dep_failed is terminal -- no outgoing transitions
}
```

### Example 2: DependencyResolver Core Logic
```go
// dag/resolver.go
type DependencyResolver struct {
    depStore    DependencyStore
    jobStore    JobStore
    txPool      TxBeginner
    logger      *slog.Logger
}

// OnJobCompleted implements CompletionHook.
func (r *DependencyResolver) OnJobCompleted(ctx context.Context, jobID, scheduleID string, finalState domain.State) error {
    // 1. Find all downstream edges where this job is upstream
    edges, err := r.depStore.FindDownstreamEdges(ctx, jobID, scheduleID)
    if err != nil {
        return fmt.Errorf("find downstream edges: %w", err)
    }
    if len(edges) == 0 {
        return nil // No downstream dependents
    }

    // 2. Group edges by downstream job
    grouped := groupEdgesByDownstream(edges)

    // 3. Resolve each downstream
    for downstreamKey, edgeGroup := range grouped {
        if err := r.resolveDownstream(ctx, downstreamKey, finalState); err != nil {
            r.logger.Error("failed to resolve downstream",
                "upstream_job_id", jobID,
                "downstream_job_id", downstreamKey,
                "error", err,
            )
            // Continue with other downstreams -- best effort
        }
    }
    return nil
}
```

### Example 3: Gate Evaluation Logic
```go
func evaluateGate(edges []DependencyEdge) (resolved bool, failed bool) {
    // Group edges by gate mode and evaluate each group
    for _, edge := range edges {
        switch edge.GateMode {
        case "all":
            if edge.UpstreamStatus == "failed" || edge.UpstreamStatus == "timed_out" ||
               edge.UpstreamStatus == "dead_lettered" || edge.UpstreamStatus == "dep_failed" {
                return false, true // Immediate failure
            }
            if edge.UpstreamStatus != "succeeded" {
                return false, false // Still waiting
            }
        case "any":
            if edge.UpstreamStatus == "succeeded" {
                return true, false // One success is enough
            }
            // Check if ALL upstreams failed
        case "threshold":
            // Count succeeded upstreams, compare with threshold_count
        }
    }
    // ... final evaluation
}
```

### Example 4: Timeout Sweep Query
```go
// Query for pending_deps jobs past their timeout deadline
const sweepQuery = `
    UPDATE jobs
    SET state = 'dep_failed',
        version = version + 1,
        updated_at = NOW()
    WHERE state = 'pending_deps'
      AND created_at + (COALESCE(dep_timeout_ms, $1) * INTERVAL '1 millisecond') < NOW()
    RETURNING job_id, schedule_id`
```

### Example 5: Force-Resolve Control Plane Extension
```go
// Extend control/service.go validActions
var validActions = map[string]struct{}{
    "pause":         {},
    "resume":        {},
    "drain":         {},
    "force_resolve": {},  // NEW: unblock pending_deps -> queued
}
```

### Example 6: DB Migration for job_dependencies
```sql
-- New migration: add job_dependencies table
CREATE TABLE job_dependencies (
    id                     BIGSERIAL PRIMARY KEY,
    downstream_job_id      TEXT NOT NULL,
    downstream_schedule_id TEXT NOT NULL,
    upstream_job_id        TEXT NOT NULL,
    upstream_schedule_id   TEXT NOT NULL,
    gate_mode              TEXT NOT NULL DEFAULT 'all',
    threshold_count        INT,
    resolved               BOOLEAN NOT NULL DEFAULT FALSE,
    upstream_status        TEXT,
    created_at             TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    FOREIGN KEY (downstream_job_id, downstream_schedule_id)
        REFERENCES jobs(job_id, schedule_id),
    FOREIGN KEY (upstream_job_id, upstream_schedule_id)
        REFERENCES jobs(job_id, schedule_id)
);

CREATE INDEX idx_job_deps_upstream ON job_dependencies (upstream_job_id, upstream_schedule_id);
CREATE INDEX idx_job_deps_downstream ON job_dependencies (downstream_job_id, downstream_schedule_id);

-- Add dep_timeout_ms and dep_metadata columns to jobs table
ALTER TABLE jobs ADD COLUMN dep_timeout_ms BIGINT;
ALTER TABLE jobs ADD COLUMN dep_metadata JSONB;

-- Partial index for timeout sweep
CREATE INDEX idx_jobs_pending_deps ON jobs (created_at)
    WHERE state = 'pending_deps';

-- Update table comment for new states
COMMENT ON TABLE jobs IS 'Valid states: queued, running, paused, cancelled, timed_out, succeeded, failed, dead_lettered, skipped, pending_deps, dep_failed';
```

## State of the Art

| Old Approach | Current Approach | When Changed | Impact |
|--------------|------------------|--------------|--------|
| Airflow-style scheduler polling | Event-driven resolution on completion | Standard in modern workflow engines | Lower latency, less DB load |
| Centralized DAG controller | Decentralized per-completion evaluation | Common in distributed schedulers | Better scalability, no single bottleneck |
| Percentage-based thresholds | Explicit count thresholds | User decision | Simpler semantics, no rounding ambiguity |

**Existing codebase foundations:**
- `service/dag.go` already has cycle detection (DFS with white-grey-black coloring) -- reuse at submission time
- `domain.ScheduleDefinition.DependsOn` field already exists (JSONB array of schedule IDs) -- this is the schedule-level DAG, job-level dependencies are derived from it
- `wsResultHandler` in main.go is the completion path for WS executors -- needs the hook
- `dispatch.Dispatcher.handleSuccess` is the completion path for in-process executors -- needs the hook

## Open Questions

1. **Job-level vs schedule-level dependencies**
   - What we know: `ScheduleDefinition.DependsOn` stores schedule-level dependencies. Phase 9 is about runtime (job-level) resolution.
   - What's unclear: How are job-level dependencies created? When the materializer creates a job for schedule B (which depends on schedule A), does it find the latest job for schedule A and create a `job_dependencies` edge?
   - Recommendation: The materializer (or a post-materialization hook) should look up the most recent job for each upstream schedule and create `job_dependencies` rows. Jobs for schedules with `depends_on` should be created in `pending_deps` state instead of `queued`. This is a natural extension point: if `len(def.DependsOn) > 0`, set initial state to `pending_deps` and insert dependency edges.

2. **Cross-partition dependencies**
   - What we know: Jobs are partitioned by schedule_id. Two schedules with a dependency edge may be on different partitions (owned by different nodes).
   - What's unclear: Does the completion hook need to handle cross-partition resolution?
   - Recommendation: Yes. The dependency resolution queries the `job_dependencies` table globally (not partition-scoped). The upstream's completion hook runs on the node that completed the upstream job, and it resolves the downstream regardless of which partition the downstream is on. This works because PostgreSQL is the source of truth and both nodes access the same DB.

3. **Resolution ordering for multiple downstreams**
   - What we know: An upstream job may have multiple downstream dependents.
   - What's unclear: Should they be resolved in order or concurrently?
   - Recommendation: Resolve sequentially within the completion hook (iterate over grouped edges, resolve each downstream). This is simpler and the number of downstream dependents per upstream is typically small. If needed, concurrent resolution with a WaitGroup could be added later.

## Sources

### Primary (HIGH confidence)
- Codebase analysis: `internal/domain/job.go` -- existing job states and FSM transitions
- Codebase analysis: `internal/dispatch/dispatcher.go` -- completion paths (handleSuccess, handleRetry, handleDeadLetter)
- Codebase analysis: `internal/service/dag.go` -- existing cycle detection algorithm
- Codebase analysis: `internal/repository/job.go` -- job store interface and pgx implementation
- Codebase analysis: `internal/wsconn/hub.go` -- ResultHandler interface for WS completion hook
- Codebase analysis: `cmd/tick-engine/main.go` -- wsResultHandler bridge, dispatch queue drain, wiring
- Codebase analysis: `internal/dispatch/recovery.go` -- RecoveryScanner.RunPeriodic pattern (sweep model)
- Codebase analysis: `internal/control/service.go` -- CommandService pattern for force-resolve extension
- Codebase analysis: `internal/config/config.go` -- Config structure and defaults pattern
- Codebase analysis: `internal/observability/metrics.go` -- AllowedLabels and metric registration pattern

### Secondary (MEDIUM confidence)
- DAG resolution in distributed schedulers is a well-established pattern (Airflow, Temporal, Prefect). The event-driven completion hook approach is standard.
- Per-edge gate configuration is less common (most systems use per-node gates) but technically sound and aligns with user's locked decision.

## Metadata

**Confidence breakdown:**
- Standard stack: HIGH -- all components already in go.mod, no new dependencies needed
- Architecture: HIGH -- extends established codebase patterns (FSM, repository, background sweep, control plane, completion hooks)
- Pitfalls: HIGH -- race conditions and cascade behavior are well-understood problems with known solutions (row locking, bounded recursion)

**Research date:** 2026-02-25
**Valid until:** 2026-03-27 (30 days -- stable domain, no external dependencies)
