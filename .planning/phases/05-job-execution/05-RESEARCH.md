# Phase 5: Job Execution - Research

**Researched:** 2026-02-24
**Domain:** Distributed job execution with retry, timeout, dead-letter handling in Go/PostgreSQL
**Confidence:** HIGH

## Summary

Phase 5 builds the execution engine that transforms queued jobs (created by the Phase 4 materializer) into executed work. The architecture follows a Dispatcher pattern embedded in the scheduler process, routing jobs by type to registered in-process handlers. The Dispatcher manages the full lifecycle: claiming queued jobs, dispatching to handlers, tracking heartbeats for timeout detection, processing results for retry or dead-lettering, and recovering orphaned jobs on partition reassignment.

The codebase already has all foundational infrastructure in place: the `Job` domain model with FSM transitions, the `Run` model for execution attempts, the `DeadLetter` model for terminal failures, the `jobs`/`runs`/`dead_letters` tables with appropriate indexes (including `idx_jobs_tenant_state_time`, `idx_jobs_partition`, `idx_runs_tenant_retry`), and the materializer that creates jobs in `queued` state. The `ScheduleDefinition` carries `RetryConfig` as JSONB and `TimeoutMs` per schedule, and the `TenantQuotaConfig` already has `MaxConcurrentJobs`.

**Primary recommendation:** Build an in-process Dispatcher in a new `internal/dispatch` package that receives jobs from the materializer (or fetches queued jobs from the DB), routes them to type-registered `Handler` implementations, manages automatic heartbeats via goroutines, enforces timeouts via context cancellation, applies retry policies with exponential backoff + jitter, and dead-letters exhausted jobs. Use `SELECT ... FOR UPDATE SKIP LOCKED` for job claiming from DB, and a `CTE UPDATE ... RETURNING` pattern for atomic claim-and-transition.

<user_constraints>
## User Constraints (from CONTEXT.md)

### Locked Decisions
- **Scheduler pushes to executor** -- executors never access DB directly
- **Type-filtered routing** -- each executor registers which job types it can handle; scheduler routes jobs to matching executors
- **Dispatcher component** -- a Dispatcher sits between scheduler and executors, decoupling scheduling logic from execution management
- **Dispatcher is embedded** in the scheduler process (not a separate service), can be extracted later
- **No executor available = immediate failure** -- if no executor handles a job type, fail the job immediately (retry policy applies)
- **Direct handoff from materializer** -- materializer creates jobs and hands them directly to the local Dispatcher (no separate DB poll loop)
- **Partition reassignment handles orphans** -- when a node dies, the new partition owner's materializer re-processes; no separate orphan reaper needed
- **Phase 5 Dispatcher Scope**: job routing by type, in-process handler execution, retry engine, heartbeat/timeout tracking, dead-letter
- **Interface + func adapter** -- define a `Handler` interface with `Execute(ctx, job) error`, plus `HandleFunc(...)` adapter (like http.Handler + http.HandlerFunc)
- **Automatic heartbeats** by default (Dispatcher sends on timer while handler goroutine runs)
- **Manual extend** -- handler can call `ctx.ExtendTimeout()` to request more time for long-running work
- **Context cancellation** -- handler receives `context.Context` cancelled on timeout/cancel; handler should respect `ctx.Done()`
- **Structured error returns** -- handler returns a `Result` type with error, error code, retryable bool, and optional metadata; Dispatcher uses these for retry/dead-letter decisions
- **Both type defaults and schedule overrides** -- task types have default retry config, individual schedules can override
- **Default policy**: 3 max attempts, exponential backoff (base 1s, max 60s), full jitter
- **Retry window enforced** -- retries stop if window expires even if max attempts remain; job goes to dead-letter
- **Three failure modes** (FAIL-05): retry-with-backoff (default), fail-fast (no retries, immediate dead-letter), dead-letter-only (skip retries, straight to DLQ)
- **Heartbeat-based via Dispatcher** -- Dispatcher sends automatic heartbeats while handler runs; marks job timed out when heartbeat stops
- **Best-effort cancel** on timeout -- Dispatcher sends cancel signal to executor (via context cancellation for in-process), then marks job timed out regardless of acknowledgment
- **System default timeout + schedule override** -- system-wide default (e.g., 5 min), each schedule can set its own
- **Full history captured** -- original job payload, all run attempts with individual errors, timestamps, executor info, retry policy applied
- **Both individual and bulk replay** -- API endpoint for replaying single dead-letter by ID, plus bulk replay by filter (tenant, schedule, error type, time range)
- **New idempotency key on replay** -- replayed jobs get fresh idempotency keys, treated as distinct execution attempts
- **Configurable retention** -- system default retention (e.g., 30 days), per-tenant override possible; auto-cleanup after expiry
- **Re-scan and fail stale jobs** -- new partition owner scans for 'running' jobs with expired heartbeats on newly-acquired partitions, marks as failed (retry policy handles rest)
- **Recover queued jobs too** -- new owner re-dispatches any queued jobs from dead node's partitions
- **Phase 2 reassignment + recovery scan is sufficient** for FAIL-03
- **Dispatcher enforces at dispatch time** -- checks per-tenant concurrent limit before dispatching
- **Global concurrency via DB** -- count running jobs per tenant from DB for cross-node accuracy
- **Backpressure policy on limit** -- when tenant hits concurrency limit, apply tenant's backpressure/misfire policy (may skip or delay jobs)
- **Both per-tenant and per-executor limits** -- per-tenant prevents monopolization, per-executor prevents overload; executor reports its capacity on registration

### Claude's Discretion
- Exact heartbeat interval and timeout detection thresholds
- DB query strategy for global concurrency counting (count query vs maintained counter)
- Internal Dispatcher data structures and goroutine design
- Recovery scan timing and batch sizes
- Exact retry backoff calculation implementation

### Deferred Ideas (OUT OF SCOPE)
- WebSocket transport for remote multi-language executors (Java, TypeScript) -- Phase 7
- Push-hint delivery from time wheel -- Phase 7
- Tenant priority levels affecting dispatch ordering -- Phase 7
- Tenant saturation auto-switching to aggressive misfire policies -- Phase 7
- Built-in common executors (bash script, HTTP call, gRPC call) as standalone processes -- post Phase 7
</user_constraints>

<phase_requirements>
## Phase Requirements

| ID | Description | Research Support |
|----|-------------|-----------------|
| EXEC-01 | System guarantees at-least-once delivery for all scheduled jobs | Materializer creates jobs in `queued` state; Dispatcher claims and executes; failed jobs retry back to `queued`; partition reassignment recovers orphans. SELECT FOR UPDATE SKIP LOCKED pattern ensures exactly one worker processes each job. |
| EXEC-02 | Tasks execute across a pool of distributed workers | Each scheduler node embeds a Dispatcher with registered handlers. Multiple nodes each own partitions, materialize jobs, and execute locally. Per-executor capacity limits prevent overload. |
| EXEC-03 | Failed tasks retry with configurable backoff, max attempts, jitter, and retry window | RetryConfig stored as JSONB on ScheduleDefinition; parsed into RetryPolicy struct; retry engine computes next attempt time using exponential backoff with full jitter; retry window enforced as hard stop. |
| EXEC-04 | System enforces per-task timeout and marks stuck tasks as failed | Dispatcher wraps handler execution with context.WithTimeout; automatic heartbeat goroutine updates last_heartbeat_at; heartbeat miss detection marks job as timed_out; context cancellation signals handler. |
| EXEC-07 | Jobs exhausting all retries move to a dead-letter queue for inspection and replay | Dead-letter entry captures full context (payload, all run attempts, errors, retry policy); replay API creates new job with fresh idempotency key; bulk replay supported by filter. |
| FAIL-01 | Failed jobs automatically retry per their configured retry policy | On handler failure, Dispatcher checks retryable flag, remaining attempts, retry window; if eligible, transitions job to `queued` with computed retry_at; if exhausted, dead-letters. |
| FAIL-03 | System self-heals on node loss by redistributing partitions and reconciling work | Phase 2 partition reassignment already handles redistribution. This phase adds recovery scan: new owner queries `running` jobs with expired heartbeats on acquired partitions, fails them (retry policy takes over), and re-dispatches queued jobs. |
| FAIL-05 | Each task defines its own failure policy: retry with backoff, fail-fast, or dead-letter | Three failure modes mapped to RetryConfig: `retry_with_backoff` (default 3 attempts, exponential), `fail_fast` (0 retries, immediate dead-letter), `dead_letter_only` (skip retries, straight to DLQ). |
</phase_requirements>

## Standard Stack

### Core
| Library | Version | Purpose | Why Standard |
|---------|---------|---------|--------------|
| `github.com/jackc/pgx/v5` | v5.8.0 | PostgreSQL driver, connection pools, transactions | Already used throughout codebase; pgxpool provides connection management; pgx.Tx for transactional job claiming |
| `github.com/oklog/ulid/v2` | v2.1.1 | ID generation for runs, dead-letter entries | Already used for all entity IDs in the project |
| `log/slog` | stdlib | Structured logging | Already used throughout codebase for all logging |
| `context` | stdlib | Timeout propagation, cancellation | Core Go pattern for handler timeout enforcement |
| `math/rand/v2` | stdlib | Jitter calculation for retry backoff | Standard library sufficient for full jitter; no external dependency needed |
| `sync` | stdlib | Mutex for handler registry, WaitGroup for goroutine coordination | Standard patterns for concurrent Dispatcher internals |

### Supporting
| Library | Version | Purpose | When to Use |
|---------|---------|---------|-------------|
| `encoding/json` | stdlib | RetryConfig JSONB parsing, dead-letter metadata serialization | Parsing ScheduleDefinition.RetryConfig into typed RetryPolicy struct |
| `time` | stdlib | Backoff calculation, heartbeat intervals, timeout enforcement | All timing operations in retry engine and heartbeat tracker |

### Alternatives Considered
| Instead of | Could Use | Tradeoff |
|------------|-----------|----------|
| Hand-rolled retry math | `github.com/cenkalti/backoff/v4` | External dependency for simple math; full jitter is ~5 lines of code; project favors minimal dependencies |
| Hand-rolled Dispatcher | River/Faktory-style library | Project needs custom Dispatcher tightly integrated with partition ownership and materializer; off-the-shelf libraries don't fit the embedded push model |
| In-process heartbeats | DB-based heartbeat column | In-process is simpler for Phase 5; DB heartbeat column needed for cross-node timeout detection (added in this phase) |

**Installation:**
No new dependencies required. All libraries already in go.mod.

## Architecture Patterns

### Recommended Project Structure
```
internal/
├── dispatch/                 # NEW: Dispatcher, Handler interface, retry engine
│   ├── dispatcher.go         # Core Dispatcher: routing, lifecycle, heartbeat tracking
│   ├── handler.go            # Handler interface, HandleFunc adapter, Result type
│   ├── retry.go              # RetryPolicy parsing, backoff calculation, retry engine
│   ├── heartbeat.go          # Heartbeat tracker, timeout detection
│   ├── recovery.go           # Partition recovery scan for orphaned jobs
│   ├── context.go            # Extended context with ExtendTimeout capability
│   └── dispatcher_test.go    # Unit tests with mock handlers
├── repository/
│   ├── job.go                # EXTEND: Add claim, update state, query by partition+state
│   ├── run.go                # NEW: Run repository (insert, complete, fail)
│   └── dead_letter.go        # NEW: Dead-letter repository (insert, query, replay)
├── domain/
│   ├── job.go                # EXTEND: Add RetryConfig type, heartbeat fields
│   └── run.go                # EXISTS: Already has Run struct and FSM
├── scheduler/
│   └── materializer.go       # EXTEND: Hand off created jobs to Dispatcher
├── api/
│   └── handler/
│       └── dead_letter.go    # NEW: Dead-letter query and replay endpoints
└── config/
    └── config.go             # EXTEND: Add DispatcherConfig section
```

### Pattern 1: Dispatcher with Handler Registry
**What:** Central Dispatcher maintains a map of `handlerRef` string to `Handler` interface. When a job is dispatched, it looks up the handler by the job's `HandlerRef` (from ScheduleDefinition). If no handler is registered, the job immediately fails.
**When to use:** Always -- this is the core dispatch pattern.
**Example:**
```go
// Handler is the interface that job executors implement.
// Modeled after http.Handler for Go developer familiarity.
type Handler interface {
    Execute(ctx context.Context, job *domain.Job) Result
}

// HandleFunc is an adapter to allow use of ordinary functions as Handlers.
type HandleFunc func(ctx context.Context, job *domain.Job) Result

func (f HandleFunc) Execute(ctx context.Context, job *domain.Job) Result {
    return f(ctx, job)
}

// Result captures the outcome of a handler execution.
type Result struct {
    Err       error             // nil = success
    Code      string            // machine-readable error code (e.g., "TIMEOUT", "INVALID_PAYLOAD")
    Retryable bool              // hint to Dispatcher: should this be retried?
    Metadata  map[string]string // optional key-value pairs for debugging
}

// Dispatcher routes jobs to registered handlers.
type Dispatcher struct {
    mu       sync.RWMutex
    handlers map[string]Handler  // handlerRef -> Handler
    // ...
}

func (d *Dispatcher) Register(handlerRef string, h Handler) {
    d.mu.Lock()
    defer d.mu.Unlock()
    d.handlers[handlerRef] = h
}
```

### Pattern 2: Automatic Heartbeat with Context Extension
**What:** When the Dispatcher starts executing a handler, it spawns a goroutine that periodically updates the job's `last_heartbeat_at` in the DB. The handler receives a custom context that supports `ExtendTimeout()` for long-running work. On timeout, the context is cancelled.
**When to use:** Every handler execution.
**Example:**
```go
// jobContext wraps context.Context with ExtendTimeout capability.
type jobContext struct {
    context.Context
    extendCh chan time.Duration
    cancelFn context.CancelFunc
}

func (jc *jobContext) ExtendTimeout(extra time.Duration) {
    select {
    case jc.extendCh <- extra:
    default: // non-blocking if channel full
    }
}

// executeWithHeartbeat runs the handler with automatic heartbeats.
func (d *Dispatcher) executeWithHeartbeat(ctx context.Context, job *domain.Job, handler Handler) Result {
    timeout := time.Duration(job.TimeoutMs) * time.Millisecond
    jobCtx, cancel := context.WithTimeout(ctx, timeout)
    defer cancel()

    extendCh := make(chan time.Duration, 1)
    jCtx := &jobContext{Context: jobCtx, extendCh: extendCh, cancelFn: cancel}

    // Heartbeat goroutine
    done := make(chan struct{})
    go func() {
        defer close(done)
        ticker := time.NewTicker(d.heartbeatInterval)
        defer ticker.Stop()
        for {
            select {
            case <-ticker.C:
                d.updateHeartbeat(ctx, job) // best-effort DB update
            case ext := <-extendCh:
                // Extend the deadline by creating new context
                // (implementation detail: reset timer)
            case <-jobCtx.Done():
                return
            }
        }
    }()

    result := handler.Execute(jCtx, job)
    cancel()  // stop heartbeat goroutine
    <-done    // wait for it to exit
    return result
}
```

### Pattern 3: CTE-based Atomic Job Claiming (for recovery/re-dispatch)
**What:** Use a Common Table Expression (CTE) to atomically select and update a queued job in a single round-trip, using `FOR UPDATE SKIP LOCKED` to avoid contention.
**When to use:** During partition recovery scan and when re-dispatching queued jobs after node failure.
**Example:**
```sql
-- Claim up to N queued jobs for a set of partitions
WITH claimable AS (
    SELECT job_id, schedule_id
    FROM jobs
    WHERE state = 'queued'
      AND partition_id = ANY($1)
    ORDER BY scheduled_time ASC
    LIMIT $2
    FOR UPDATE SKIP LOCKED
)
UPDATE jobs j
SET state = 'running', updated_at = NOW(), version = version + 1
FROM claimable c
WHERE j.job_id = c.job_id AND j.schedule_id = c.schedule_id
RETURNING j.*;
```

### Pattern 4: Exponential Backoff with Full Jitter
**What:** Compute retry delay as `random(0, min(maxDelay, baseDelay * 2^attempt))`. Full jitter provides the best distribution to avoid thundering herd.
**When to use:** Computing `retry_at` for failed retryable jobs.
**Example:**
```go
// ComputeRetryDelay calculates the next retry delay with full jitter.
func ComputeRetryDelay(attempt int, baseDelay, maxDelay time.Duration) time.Duration {
    // Exponential: baseDelay * 2^attempt
    exp := baseDelay * (1 << uint(attempt))
    if exp > maxDelay || exp <= 0 { // overflow protection
        exp = maxDelay
    }
    // Full jitter: uniform random in [0, exp)
    return time.Duration(rand.Int64N(int64(exp)))
}
```

### Pattern 5: Direct Handoff from Materializer to Dispatcher
**What:** Instead of a separate poll loop, the materializer calls into the Dispatcher after creating a job. The Dispatcher decides whether to execute immediately (if handler available and concurrency allows) or leave it queued for later pickup.
**When to use:** Normal flow -- materializer creates job, hands off to Dispatcher.
**Example:**
```go
// In materializer.go, after job insert succeeds:
if d.dispatcher != nil {
    d.dispatcher.Dispatch(ctx, job)
}
```

### Anti-Patterns to Avoid
- **Polling loop for job claiming:** The CONTEXT.md explicitly locks "direct handoff from materializer." Do NOT build a separate poll loop for normal flow. Only use DB queries during recovery scans.
- **Blocking the materializer on execution:** The Dispatcher.Dispatch call must be non-blocking (enqueue internally or spawn goroutine). The materializer must continue processing other schedules.
- **Global mutex for dispatch:** Use per-tenant or per-handler-type concurrency tracking, not a single global lock.
- **Ignoring the retry window:** Always check `retry_window_ms` expiry before scheduling another attempt. A job can exhaust its window before exhausting its max attempts.
- **Heartbeat updates in handler goroutine:** Heartbeats must be sent by the Dispatcher (separate goroutine), not by the handler itself. The handler only calls `ExtendTimeout()`.

## Don't Hand-Roll

| Problem | Don't Build | Use Instead | Why |
|---------|-------------|-------------|-----|
| Exponential backoff with jitter | Custom retry framework | Simple math function (~10 lines) using `math/rand/v2` | The algorithm is trivial: `rand.Int64N(min(max, base * 2^attempt))`. A library adds dependency for no gain. |
| ULID generation | Custom ID generation | `github.com/oklog/ulid/v2` already in use | ULIDs are time-sortable, unique, and the project standard |
| Connection pooling | Custom pool management | `pgxpool` already configured | Two pools (General + Lease) already exist; Dispatcher uses General pool |
| Job state machine | Ad-hoc state checks | Existing `domain.ValidateTransition` + `JobTransitions` map | FSM already defined in domain/job.go with proper transition validation |
| Run state machine | Ad-hoc state checks | Existing `domain.ValidateTransition` + `RunTransitions` map | FSM already defined in domain/run.go |
| JSON config parsing | Manual struct mapping | `encoding/json.Unmarshal` into typed `RetryPolicy` struct | RetryConfig is already JSONB in the DB; parse to typed Go struct |

**Key insight:** The project already has all the building blocks -- domain models, FSMs, DB schemas, indexes, and the materializer pipeline. Phase 5 is about connecting them with a Dispatcher that manages the execution lifecycle.

## Common Pitfalls

### Pitfall 1: Heartbeat Interval Too Close to Timeout
**What goes wrong:** If heartbeat interval is 5s and timeout is 10s, a single missed heartbeat (due to GC pause, DB latency) triggers false timeout.
**Why it happens:** Aggressive timeout detection with insufficient buffer.
**How to avoid:** Use heartbeat interval = timeout / 5 (or less). Recommended: 5s heartbeat, 30s missed-heartbeat threshold for timeout detection. The actual job timeout (from `TimeoutMs`) is enforced via context deadline separately from heartbeat-based timeout detection.
**Warning signs:** Spurious timeout errors in logs for jobs that are actually running fine.

### Pitfall 2: Retry Storm After Node Recovery
**What goes wrong:** When a node dies and partitions are reassigned, the new owner fails all running jobs at once, causing a burst of retries that overwhelm the system.
**Why it happens:** All orphaned jobs retry simultaneously with similar backoff values.
**How to avoid:** Jitter in the recovery scan (stagger the fail-and-retry processing). Also, the full jitter in backoff calculation naturally spreads retries. Process recovery in batches (e.g., 50 at a time) with short pauses between batches.
**Warning signs:** Spike in DB connections and CPU after partition reassignment.

### Pitfall 3: Job Stuck in Running State Forever
**What goes wrong:** A job transitions to `running` but the handler panics or the goroutine leaks, so no completion/failure is ever recorded. Without heartbeat-based detection, the job stays `running` forever.
**Why it happens:** Handler panics are caught by the Dispatcher's recover, but if the heartbeat goroutine also dies, no one detects the issue.
**How to avoid:** The Dispatcher must wrap handler execution in a `defer recover()` and always produce a Result (even on panic). The recovery scan catches jobs where both handler and heartbeat died (e.g., process crash).
**Warning signs:** Jobs in `running` state with `last_heartbeat_at` far in the past.

### Pitfall 4: Dead-Letter Metadata Loss
**What goes wrong:** Dead-letter entry captures only the final error, losing the history of all previous attempts and their errors.
**Why it happens:** Only storing `final_error` from the last run.
**How to avoid:** The `metadata` JSONB column on `dead_letters` must include ALL run attempts with their individual errors, timestamps, and result codes. Build the metadata payload from the `runs` table before dead-lettering.
**Warning signs:** Operators can't debug why a job failed because they only see the last error.

### Pitfall 5: Race Between Materializer Handoff and Partition Loss
**What goes wrong:** Materializer creates a job and hands it to Dispatcher, but between creation and execution the node loses the partition. The job executes on a node that no longer owns the partition, potentially conflicting with the new owner.
**Why it happens:** Partition ownership can change between transaction commit and Dispatcher execution.
**How to avoid:** The Dispatcher should verify partition ownership (via `FencingToken`) before starting execution. If the partition is no longer owned, skip the job -- the new owner will pick it up via recovery scan. This is a best-effort check; the fencing token on DB writes provides the ultimate protection.
**Warning signs:** Occasional `ErrStaleFencingToken` errors during job state transitions.

### Pitfall 6: Retry Window vs Max Attempts Confusion
**What goes wrong:** A job has 10 max attempts but a 30-second retry window. After 3 attempts taking 25 seconds of backoff, the window expires. If the code only checks max attempts, it schedules 7 more attempts that will all be rejected.
**Why it happens:** Checking only one condition when both must be satisfied.
**How to avoid:** Always check BOTH: `attempt < maxAttempts AND now + nextBackoff < retryWindowEnd`. If either fails, dead-letter immediately.
**Warning signs:** Jobs dead-lettered with fewer attempts than max_attempts (this is correct behavior, not a bug).

## Code Examples

### Claiming Queued Jobs for Recovery
```go
// ClaimQueuedJobs claims up to limit queued jobs from the given partitions
// using SELECT FOR UPDATE SKIP LOCKED for contention-free claiming.
// Used during partition recovery after node failure.
func (r *pgxJobRepository) ClaimQueuedJobs(ctx context.Context, partitionIDs []int, limit int) ([]*domain.Job, error) {
    rows, err := r.pool.Query(ctx, `
        WITH claimable AS (
            SELECT job_id, schedule_id
            FROM jobs
            WHERE state = 'queued'
              AND partition_id = ANY($1)
            ORDER BY scheduled_time ASC
            LIMIT $2
            FOR UPDATE SKIP LOCKED
        )
        UPDATE jobs j
        SET state = 'running', updated_at = NOW(), version = version + 1
        FROM claimable c
        WHERE j.job_id = c.job_id AND j.schedule_id = c.schedule_id
        RETURNING j.job_id, j.tenant_id, j.schedule_id, j.occurrence_id,
                  j.scheduled_time, j.priority, j.partition_key, j.state,
                  j.payload, j.timeout_ms, j.idempotency_key, j.partition_id,
                  j.version, j.created_at, j.updated_at`,
        partitionIDs, limit,
    )
    // ... scan rows into []*domain.Job
}
```

### Transitioning Job on Completion
```go
// CompleteJob transitions a job to succeeded and inserts a completed run record.
func (r *pgxJobRepository) CompleteJob(ctx context.Context, tx pgx.Tx, jobID, scheduleID string, result dispatch.Result) error {
    // Update job state
    _, err := tx.Exec(ctx, `
        UPDATE jobs
        SET state = 'succeeded', updated_at = NOW(), version = version + 1
        WHERE job_id = $1 AND schedule_id = $2 AND state = 'running'`,
        jobID, scheduleID,
    )
    return err
}
```

### Failing a Job and Computing Retry
```go
// FailAndRetry transitions a job back to queued with a retry_at time,
// and inserts a failed run record.
func (r *pgxJobRepository) FailAndRetry(ctx context.Context, tx pgx.Tx, jobID, scheduleID string, retryAt time.Time, runErr string) error {
    // Fail the current run
    // ... insert run with state='aborted', error=runErr

    // Transition job back to queued for retry
    _, err := tx.Exec(ctx, `
        UPDATE jobs
        SET state = 'queued', updated_at = NOW(), version = version + 1
        WHERE job_id = $1 AND schedule_id = $2 AND state = 'running'`,
        jobID, scheduleID,
    )
    return err
}
```

### Inserting Dead-Letter Entry
```go
// InsertDeadLetter creates a dead-letter entry with full execution history.
func (r *pgxDeadLetterRepository) Insert(ctx context.Context, tx pgx.Tx, dl *domain.DeadLetter) error {
    _, err := tx.Exec(ctx, `
        INSERT INTO dead_letters (dead_letter_id, tenant_id, job_id, schedule_id, final_error, final_state, attempt_count, metadata, created_at)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NOW())`,
        dl.ID.String(), dl.TenantID.String(), dl.JobID.String(), dl.ScheduleID.String(),
        dl.FinalError, dl.FinalState, dl.AttemptCount, dl.Metadata,
    )
    return err
}
```

### RetryPolicy Parsing from JSONB
```go
// RetryPolicy is the typed representation of ScheduleDefinition.RetryConfig JSONB.
type RetryPolicy struct {
    MaxAttempts   int           `json:"max_attempts"`    // Default: 3
    BaseDelayMs   int64         `json:"base_delay_ms"`   // Default: 1000 (1s)
    MaxDelayMs    int64         `json:"max_delay_ms"`    // Default: 60000 (60s)
    Jitter        string        `json:"jitter"`          // "full" (default), "none"
    RetryWindowMs int64         `json:"retry_window_ms"` // 0 = no window limit
    FailureMode   string        `json:"failure_mode"`    // "retry" (default), "fail_fast", "dead_letter"
}

// DefaultRetryPolicy returns the system default per CONTEXT.md.
func DefaultRetryPolicy() RetryPolicy {
    return RetryPolicy{
        MaxAttempts:   3,
        BaseDelayMs:   1000,
        MaxDelayMs:    60000,
        Jitter:        "full",
        RetryWindowMs: 0,
        FailureMode:   "retry",
    }
}

// ParseRetryPolicy parses RetryConfig JSONB, filling in defaults for missing fields.
func ParseRetryPolicy(raw json.RawMessage) RetryPolicy {
    defaults := DefaultRetryPolicy()
    if len(raw) == 0 || string(raw) == "null" {
        return defaults
    }
    var policy RetryPolicy
    if err := json.Unmarshal(raw, &policy); err != nil {
        return defaults
    }
    // Fill zero values with defaults
    if policy.MaxAttempts <= 0 { policy.MaxAttempts = defaults.MaxAttempts }
    if policy.BaseDelayMs <= 0 { policy.BaseDelayMs = defaults.BaseDelayMs }
    if policy.MaxDelayMs <= 0 { policy.MaxDelayMs = defaults.MaxDelayMs }
    if policy.Jitter == "" { policy.Jitter = defaults.Jitter }
    if policy.FailureMode == "" { policy.FailureMode = defaults.FailureMode }
    return policy
}
```

### Concurrency Check Before Dispatch
```go
// CountRunningJobsForTenant returns the number of currently running jobs for a tenant.
// Used by Dispatcher to enforce per-tenant concurrency limits before dispatching.
func (r *pgxJobRepository) CountRunningJobsForTenant(ctx context.Context, tenantID string) (int, error) {
    var count int
    err := r.pool.QueryRow(ctx, `
        SELECT COUNT(*)
        FROM jobs
        WHERE tenant_id = $1 AND state = 'running'`,
        tenantID,
    ).Scan(&count)
    return count, err
}
```

## State of the Art

| Old Approach | Current Approach | When Changed | Impact |
|--------------|------------------|--------------|--------|
| Polling-based job claiming from DB | Direct handoff from materializer + recovery scan only | This project's design decision | Eliminates unnecessary DB load; jobs execute immediately after materialization |
| Separate reaper process for orphaned jobs | Partition reassignment triggers recovery scan | This project's design decision | Simpler architecture; no additional process to manage |
| Fixed retry delays | Exponential backoff with full jitter | Industry standard since AWS 2015 article | Prevents thundering herd; well-established pattern |
| External heartbeat service | In-process heartbeat goroutine per job | Standard for embedded executors | Lower latency; no external dependency; DB column tracks cross-node state |

**Deprecated/outdated:**
- `SELECT FOR UPDATE` without `SKIP LOCKED`: Causes lock contention and deadlocks in multi-worker scenarios. Always use `SKIP LOCKED` for queue patterns.
- Process-per-worker model: Go's goroutine model eliminates the need for separate processes per worker, dramatically reducing DB connection pressure.

## Schema Changes Required

### New Columns
```sql
-- Add heartbeat tracking to jobs table for timeout detection
ALTER TABLE jobs ADD COLUMN last_heartbeat_at TIMESTAMPTZ;
ALTER TABLE jobs ADD COLUMN handler_ref TEXT NOT NULL DEFAULT '';

-- Add index for recovery scan: find running jobs with stale heartbeats
CREATE INDEX idx_jobs_partition_state_heartbeat
    ON jobs (partition_id, state, last_heartbeat_at)
    WHERE state = 'running';

-- Add index for queued job recovery: find queued jobs on specific partitions
CREATE INDEX idx_jobs_partition_queued
    ON jobs (partition_id, scheduled_time)
    WHERE state = 'queued';

-- Add index for tenant concurrency counting
CREATE INDEX idx_jobs_tenant_running
    ON jobs (tenant_id)
    WHERE state = 'running';

-- Extend dead_letters for replay support
ALTER TABLE dead_letters ADD COLUMN replay_of TEXT;       -- dead_letter_id of original (NULL for originals)
ALTER TABLE dead_letters ADD COLUMN expires_at TIMESTAMPTZ; -- for retention cleanup
CREATE INDEX idx_dead_letters_expires ON dead_letters (expires_at) WHERE expires_at IS NOT NULL;
```

### New Tables
None required -- `jobs`, `runs`, and `dead_letters` tables already exist with appropriate structures.

## Configuration Additions

```toml
[dispatcher]
heartbeat_interval = "5s"         # How often to send heartbeats for running jobs
heartbeat_timeout = "30s"         # How long without heartbeat before marking timed out
default_timeout_ms = 300000       # Default job timeout (5 min) if schedule doesn't specify
max_concurrent_per_executor = 100 # Max concurrent jobs this executor can run
recovery_batch_size = 50          # Jobs per batch during recovery scan
recovery_scan_interval = "30s"    # How often to scan for orphaned jobs on owned partitions
dead_letter_retention_days = 30   # Default retention for dead-letter entries
```

## Dispatcher Design Recommendations (Claude's Discretion)

### Heartbeat Interval and Timeout Thresholds
- **Heartbeat interval:** 5 seconds -- frequent enough for timely detection, infrequent enough to avoid DB pressure
- **Heartbeat timeout threshold:** 30 seconds (6 missed heartbeats) -- provides generous buffer for GC pauses, transient DB latency
- **Job timeout:** Enforced via `context.WithTimeout` using `Job.TimeoutMs`; independent of heartbeat-based detection
- **Rationale:** The heartbeat mechanism detects dead processes (crash, network partition). The context timeout enforces actual execution duration limits. These are independent concerns.

### DB Query Strategy for Global Concurrency
- **Recommendation: COUNT query** -- `SELECT COUNT(*) FROM jobs WHERE tenant_id = $1 AND state = 'running'`
- **Why not a maintained counter:** Counter requires careful increment/decrement in every transition path (success, failure, timeout, crash recovery). A single missed decrement causes a permanent off-by-one. The COUNT query is always accurate and the `idx_jobs_tenant_running` partial index makes it fast.
- **Cache consideration:** For high-throughput tenants, cache the count for 1-2 seconds to avoid per-job DB round-trips. Use `sync.Map` keyed by tenant_id with TTL.

### Internal Dispatcher Data Structures
- **Handler registry:** `sync.RWMutex`-protected `map[string]Handler` (handlerRef -> Handler)
- **Active job tracking:** `sync.Map` of `jobID -> *activeJob` where `activeJob` holds cancel func, heartbeat ticker, start time
- **Per-executor semaphore:** Buffered channel `chan struct{}` sized to `maxConcurrentPerExecutor` to limit goroutine count
- **Per-tenant tracking:** `sync.Map` of `tenantID -> *int64` (atomic counter) for fast local concurrency estimate, reconciled with DB periodically

### Recovery Scan Timing and Batch Sizes
- **Scan interval:** 30 seconds -- balances detection speed vs DB load
- **Batch size:** 50 jobs per scan iteration -- prevents holding locks too long
- **Stagger on startup:** Random jitter of 0-10s before first recovery scan to prevent all nodes scanning simultaneously after cluster restart
- **Scope:** Only scan partitions this node owns (from `PartitionOwner.OwnedPartitions()`)

### Retry Backoff Calculation
- **Algorithm:** Full jitter exponential backoff per AWS recommendation
- **Formula:** `delay = random(0, min(maxDelay, baseDelay * 2^attempt))`
- **Implementation:** Use `math/rand/v2.Int64N` for uniform random distribution
- **Overflow protection:** Cap `2^attempt` multiplication; if result exceeds `maxDelay` or overflows, use `maxDelay`

## Open Questions

1. **Handler registration timing**
   - What we know: Handlers are registered on the Dispatcher before it starts processing. The `main.go` startup sequence wires everything.
   - What's unclear: Should handler registration be dynamic (register/unregister at runtime) or static (register all at startup)?
   - Recommendation: Static registration at startup for Phase 5. Dynamic registration can be added in Phase 7 when WebSocket executors connect/disconnect.

2. **Job table `handler_ref` population**
   - What we know: `ScheduleDefinition.HandlerRef` exists and is set at schedule creation. Jobs currently don't store `handler_ref` -- it must be looked up via `schedule_id`.
   - What's unclear: Should `handler_ref` be denormalized onto the `jobs` table for faster Dispatcher lookup, or joined from `schedule_definitions`?
   - Recommendation: Add `handler_ref` TEXT column to `jobs` table (schema change above includes this). The materializer already has `def.HandlerRef` when building the job -- populate it at creation time. This avoids a join on every dispatch.

3. **Materializer-Dispatcher coupling**
   - What we know: CONTEXT.md locks "direct handoff from materializer." The materializer currently creates jobs via `JobWriter.InsertInTx`.
   - What's unclear: Exact coupling mechanism -- should the Dispatcher be injected into the Materializer, or should the Materializer emit jobs to a channel?
   - Recommendation: Inject a `Dispatcher` interface into the Materializer with a single method `Dispatch(ctx, *domain.Job)`. The Materializer calls it after successful job insertion within the same tick. The Dispatcher implementation decides whether to execute immediately or defer.

## Sources

### Primary (HIGH confidence)
- Existing codebase: `internal/domain/job.go`, `internal/domain/run.go`, `internal/domain/dead_letter.go` -- domain models and FSMs
- Existing codebase: `internal/repository/job.go`, `internal/repository/occurrence.go` -- repository patterns
- Existing codebase: `internal/scheduler/materializer.go` -- job creation flow
- Existing codebase: `internal/partition/manager.go` -- partition ownership and recovery patterns
- Existing codebase: `internal/storage/migrations/` -- DB schema (jobs, runs, dead_letters tables)
- [PostgreSQL SELECT documentation](https://www.postgresql.org/docs/current/sql-select.html) -- FOR UPDATE SKIP LOCKED syntax
- [Go context package](https://pkg.go.dev/context) -- context.WithTimeout, cancellation patterns

### Secondary (MEDIUM confidence)
- [The Unreasonable Effectiveness of SKIP LOCKED](https://www.inferable.ai/blog/posts/postgres-skip-locked) -- CTE + UPDATE RETURNING pattern for atomic job claiming
- [PostgreSQL FOR UPDATE SKIP LOCKED: The One-Liner Job Queue](https://www.dbpro.app/blog/postgresql-skip-locked) -- Performance characteristics and indexing advice
- [River: a Fast, Robust Job Queue for Go + Postgres](https://brandur.org/river) -- Goroutine-based executor model, transactional job enqueue pattern
- [Retry Strategies Compared: Exponential Backoff vs Jitter](https://dev.to/rafael_panisset/retry-strategies-compared-constant-vs-exponential-backoff-vs-jitter-in-go-with-simulation-1mce) -- Full jitter implementation details
- [Better Retries with Exponential Backoff and Jitter](https://www.baeldung.com/resilience4j-backoff-jitter) -- AWS exponential backoff + jitter reference article

### Tertiary (LOW confidence)
- None -- all findings verified against official docs or codebase

## Metadata

**Confidence breakdown:**
- Standard stack: HIGH -- All libraries already in use; no new dependencies
- Architecture: HIGH -- Dispatcher pattern directly follows CONTEXT.md locked decisions; codebase structure is well-understood
- Pitfalls: HIGH -- Patterns well-documented in PostgreSQL and distributed systems literature; verified against codebase specifics
- Schema changes: HIGH -- Existing schema understood; additions are minimal and backward-compatible
- Retry algorithm: HIGH -- AWS full jitter is the industry standard; trivial to implement

**Research date:** 2026-02-24
**Valid until:** 2026-03-24 (stable domain; no fast-moving dependencies)
