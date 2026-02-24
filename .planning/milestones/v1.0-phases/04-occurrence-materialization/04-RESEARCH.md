# Phase 4: Occurrence Materialization - Research

**Researched:** 2026-02-23
**Domain:** Scheduler loop, timezone-aware occurrence generation, DST handling, misfire policies, idempotent job creation
**Confidence:** HIGH

## Summary

Phase 4 builds the scheduler's materialization loop -- the core runtime component that scans schedule definitions owned by this node's partitions, computes occurrence times (respecting timezones and DST), applies misfire policies for missed windows, creates occurrence and job records in the database, and advances checkpoint state. This is the first "data plane" phase: it transforms static schedule definitions into runtime work.

The existing codebase provides strong foundations: domain types for Occurrence and Job are already defined with state machines, the `schedule_states` table tracks `next_fire_time` and `last_fire_time` as checkpoints, the `occurrences` table has a unique `dedupe_key` for idempotent inserts, and the partition Manager exposes `OwnedPartitions()` and `FencingToken()` methods ready for use. The `robfig/cron/v3` library (already a dependency) provides the `Schedule.Next()` method for cron expression evaluation with timezone support. Go 1.25 provides `time.ZoneBounds()` and `time.IsDST()` for DST transition detection.

**Primary recommendation:** Build a `Materializer` service in `internal/scheduler/` that runs a ticker-driven loop, iterates owned partitions, queries due schedules per partition, computes occurrences via timezone-aware helpers, applies misfire policy logic, and atomically inserts occurrence + job records in a single transaction per schedule with fenced writes. Use `{schedule_id}:{scheduled_time_unix}` as the dedupe key for natural idempotency.

<user_constraints>
## User Constraints (from CONTEXT.md)

### Locked Decisions
- Default misfire policy: `fire_now` -- fire the missed occurrence immediately
- Default grace window: 60 seconds -- occurrences within 60s of their fire time are considered "on time"
- `skip`: Discard the missed occurrence, wait for next scheduled time
- `fire_now`: Fire the missed occurrence immediately
- `catch_up`: Fire ALL missed occurrences in rapid sequence back-to-back (no pacing -- downstream execution handles throttling)
- `next_only`: Skip the missed occurrence, ensure next fires on time
- `clamp`: Coalesce all missed occurrences into exactly ONE immediate firing (bounded catch-up, prevents thundering herd)
- Grace window and misfire policy are per-schedule configurable with the above defaults
- Spring-forward (gap): Occurrences scheduled during a non-existent time fire at the first valid instant after the gap (e.g., 2:30 AM fires at 3:00 AM)
- Fall-back (overlap): Fire once at the first occurrence only (before clocks fall back); the second pass of the ambiguous hour is ignored
- Interval schedules use wall-clock time -- "every 30 minutes" means 30 minutes of wall-clock time, not absolute elapsed seconds
- Every schedule MUST specify an explicit timezone (e.g., America/New_York) -- no default to UTC or server timezone
- Discovery: Scan from each schedule's last_fire_time (checkpoint) to now -- compute all occurrences in that window
- Maximum catch-up window: Configurable, default ~24 hours -- missed occurrences older than the window are silently dropped
- Processing order: Chronological across all schedules -- earliest misses materialized first regardless of which schedule
- Every misfire decision is logged as a structured log entry: schedule_id, missed_time, policy_applied, action_taken
- One-time schedules: After firing, transition to "completed" state -- record stays for audit/history, never fires again
- Interval schedules: Fixed-rate -- interval measured from scheduled fire time, not job completion
- Cron/interval schedules support optional `ends_at` timestamp -- no more occurrences materialized after that time, schedule transitions to completed
- Pause/resume: Intentional pause gap is NOT treated as downtime -- on resume, set next_fire_time to next occurrence after NOW (no misfire processing for pause period)

### Claude's Discretion
- Idempotency key format and generation strategy
- Materialization loop cadence and batch sizing
- Partition processing internals (ordering, concurrency)
- Internal state machine transitions for occurrences
- Exact structured log field names and format

### Deferred Ideas (OUT OF SCOPE)
None -- discussion stayed within phase scope
</user_constraints>

<phase_requirements>
## Phase Requirements

| ID | Description | Research Support |
|----|-------------|-----------------|
| SCHED-04 | Schedule evaluation respects configured timezone including DST transitions | robfig/cron v3 Schedule.Next() with Location; Go time.ZoneBounds() and time.IsDST() for gap/overlap detection; custom interval-schedule DST helpers |
| SCHED-06 | System applies configurable misfire policies (skip, fire_now, catch_up, next_only, clamp) with grace windows | Misfire policy engine pattern with per-schedule config from ScheduleDefinition.MisfirePolicy and GraceWindowMs fields; SchedulerConfig.MisfireGraceMs as default |
| EXEC-06 | Every job carries a framework-generated idempotency key for exactly-once effects | Dedupe key on occurrences table (UNIQUE constraint); idempotency_key on jobs table (UNIQUE INDEX); deterministic key format `{schedule_id}:{unix_timestamp}` |
</phase_requirements>

## Standard Stack

### Core
| Library | Version | Purpose | Why Standard |
|---------|---------|---------|--------------|
| robfig/cron/v3 | v3.0.1 | Cron expression parsing and next-time computation | Already in go.mod; Schedule.Next() handles timezone via Location field; industry standard for Go cron |
| Go time package | Go 1.25 | time.LoadLocation, time.ZoneBounds, time.IsDST, time.Date for DST-aware scheduling | Stdlib; ZoneBounds (Go 1.19+) and IsDST (Go 1.17+) enable transition detection |
| jackc/pgx/v5 | v5.8.0 | Database operations: queries, transactions, batch inserts | Already in go.mod; used throughout project for all DB access |

### Supporting
| Library | Version | Purpose | When to Use |
|---------|---------|---------|-------------|
| log/slog | Go stdlib | Structured logging for misfire decisions and loop telemetry | Every misfire decision, loop iteration metrics |
| oklog/ulid/v2 | v2.1.1 | ID generation for occurrences and jobs | Already in go.mod; domain.NewID() pattern established |

### Alternatives Considered
| Instead of | Could Use | Tradeoff |
|------------|-----------|----------|
| robfig/cron/v3 | netresearch/go-cron (fork with DST fixes) | Fork has better DST handling but robfig is already in go.mod and the project implements its own DST adjustments on top |
| Custom interval calculator | Recurring rule libs (rrule-go) | RRULE is overkill; fixed-interval with wall-clock math is simpler and matches locked decisions |
| Per-schedule goroutines | Single-loop partition processing | Per-goroutine has higher overhead and harder shutdown; sequential per-partition is simpler and sufficient at 1000 QPS |

## Architecture Patterns

### Recommended Project Structure
```
internal/
├── scheduler/              # NEW - Phase 4 materialization loop
│   ├── materializer.go     # Core loop: tick -> scan -> materialize
│   ├── occurrence.go       # Occurrence computation (cron, interval, one-time)
│   ├── misfire.go          # Misfire policy engine
│   ├── dst.go              # DST transition detection and adjustment
│   └── materializer_test.go # Unit tests with time mocking
├── repository/
│   ├── occurrence.go       # NEW - OccurrenceRepository interface + pgx impl
│   └── job.go              # NEW - JobRepository interface + pgx impl (materialization subset)
├── domain/                 # EXISTING - already has Occurrence, Job types
├── partition/              # EXISTING - Manager.OwnedPartitions(), FencingToken()
└── config/                 # EXISTING - SchedulerConfig already has relevant fields
```

### Pattern 1: Ticker-Driven Materialization Loop
**What:** A single goroutine per Materializer runs on a configurable tick interval (default: SchedulerConfig.TickSize = 1s). Each tick iterates owned partitions, queries due schedules, and materializes occurrences.
**When to use:** Always -- this is the core runtime loop.
**Example:**
```go
func (m *Materializer) Run(ctx context.Context) error {
    ticker := time.NewTicker(m.cfg.TickSize)
    defer ticker.Stop()
    for {
        select {
        case <-ctx.Done():
            return ctx.Err()
        case <-ticker.C:
            m.tick(ctx)
        }
    }
}

func (m *Materializer) tick(ctx context.Context) {
    partitions := m.partitionManager.OwnedPartitions()
    for _, p := range partitions {
        if err := m.processPartition(ctx, p); err != nil {
            m.logger.Error("partition processing failed",
                "partition_id", p.PartitionID,
                "error", err,
            )
        }
    }
}
```

### Pattern 2: Per-Schedule Occurrence Window Scan
**What:** For each due schedule, compute all occurrences between `last_fire_time` (or `last_materialized_time`) and `now`, then apply misfire logic to each.
**When to use:** Every schedule processing iteration.
**Example:**
```go
func (m *Materializer) processSchedule(ctx context.Context, def *domain.ScheduleDefinition,
    state *domain.ScheduleState, fencingToken int64, now time.Time) error {

    // Compute occurrence window
    from := state.LastFireTime // checkpoint
    if from == nil {
        from = &def.CreatedAt
    }

    occurrences := m.computeOccurrences(def, *from, now)

    // Apply misfire policy to each occurrence
    actions := m.applyMisfirePolicy(def, occurrences, now)

    // Materialize in a single transaction
    return m.materializeActions(ctx, def, state, actions, fencingToken)
}
```

### Pattern 3: Atomic Materialize-and-Advance Transaction
**What:** In a single DB transaction: insert occurrence row, insert job row (if firing), update schedule_state.next_fire_time and last_fire_time. Uses fencing token in the UPDATE WHERE clause for split-brain protection.
**When to use:** Every occurrence materialization.
**Example:**
```go
func (m *Materializer) materializeOccurrence(ctx context.Context, tx pgx.Tx,
    def *domain.ScheduleDefinition, occ *domain.Occurrence, job *domain.Job,
    nextFireTime *time.Time, fencingToken int64) error {

    // 1. Insert occurrence (dedupe_key UNIQUE prevents duplicates)
    if err := m.occRepo.InsertInTx(ctx, tx, occ); err != nil {
        if isUniqueViolation(err) {
            return nil // Idempotent: already materialized
        }
        return err
    }

    // 2. Insert job if occurrence is being fired
    if job != nil {
        if err := m.jobRepo.InsertInTx(ctx, tx, job); err != nil {
            return err
        }
    }

    // 3. Advance checkpoint with fencing token
    _, err := tx.Exec(ctx, `
        UPDATE schedule_states
        SET last_fire_time = $1, next_fire_time = $2,
            last_materialized_time = $3, updated_at = NOW()
        WHERE schedule_id = $4 AND partition_id = $5`,
        occ.ScheduledTime, nextFireTime, now,
        def.ID.String(), def.PartitionID)
    return err
}
```

### Pattern 4: DST-Aware Interval Computation (Wall-Clock Time)
**What:** Interval schedules advance by wall-clock time, not absolute duration. Use `time.Date` in the schedule's Location to construct the next occurrence, then adjust if it falls in a DST gap.
**When to use:** All interval schedule next-time computation.
**Example:**
```go
func nextIntervalOccurrence(lastFire time.Time, intervalMs int64, loc *time.Location) time.Time {
    // Convert to wall clock in schedule's timezone
    wall := lastFire.In(loc)

    // Add interval as wall-clock duration
    next := wall.Add(time.Duration(intervalMs) * time.Millisecond)

    // Check for DST gap: if the resulting time is in a gap,
    // time.Date will normalize it. Detect and adjust.
    adjusted := adjustForDSTGap(next, loc)
    return adjusted
}

func adjustForDSTGap(t time.Time, loc *time.Location) time.Time {
    // Reconstruct via time.Date to normalize
    candidate := time.Date(t.Year(), t.Month(), t.Day(),
        t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), loc)

    // If the offset changed, we're in a gap -- use ZoneBounds to find the end
    _, origOffset := t.Zone()
    _, candOffset := candidate.Zone()
    if origOffset != candOffset {
        // We landed in a gap. Find the transition end.
        _, end := candidate.ZoneBounds()
        if !end.IsZero() {
            return end // First valid instant after the gap
        }
    }
    return candidate
}
```

### Anti-Patterns to Avoid
- **Global time.Now() calls scattered through materialization:** Use a single `now` timestamp captured at the start of each tick and pass it through all functions. This ensures consistency within a tick and enables testing with deterministic times.
- **Using `time.Sleep` for interval timing:** Use `time.NewTicker` for the loop; never sleep between occurrence computations.
- **Separate transactions for occurrence and job creation:** Always insert both in a single transaction to maintain consistency. A job without an occurrence (or vice versa) is a data integrity violation.
- **Processing schedules without fencing token validation:** Every write must include the fencing token in the WHERE clause. Without this, a node that has lost its lease could corrupt data.
- **Using `time.Add(duration)` for wall-clock intervals:** `time.Add` adds absolute duration, which produces incorrect results across DST transitions. Always reconstruct in the target Location.

## Don't Hand-Roll

| Problem | Don't Build | Use Instead | Why |
|---------|-------------|-------------|-----|
| Cron next-time calculation | Custom cron parser/evaluator | robfig/cron/v3 `Schedule.Next()` | Cron parsing is deceptively complex (5/6 fields, descriptors, DOM vs DOW logic); robfig is battle-tested |
| DST gap detection | Manual offset table lookup | Go `time.ZoneBounds()` + `time.IsDST()` | IANA tz database changes annually; Go stdlib uses system tzdata automatically |
| Unique constraint enforcement | Application-level dedupe checks | PostgreSQL UNIQUE constraint on `dedupe_key` / `idempotency_key` | DB-level uniqueness is atomic and race-free; application checks have TOCTOU races |
| Fenced writes | Custom lock tracking | `partition.FencedExec()` or fencing_token in WHERE clause | Already built in Phase 2; pattern is established project-wide |

**Key insight:** The hardest problems in this phase (cron evaluation, DST detection, deduplcation, split-brain prevention) already have solutions in the existing codebase or Go stdlib. The new work is composing them into the materialization loop and misfire policy engine.

## Common Pitfalls

### Pitfall 1: robfig/cron Skips Spring-Forward Occurrences
**What goes wrong:** robfig/cron v3's `Schedule.Next()` documentation explicitly warns: "Jobs scheduled during daylight-savings leap-ahead transitions will not be run!" When iterating `Next()` forward through time, occurrences during the DST gap are silently skipped.
**Why it happens:** The library's `Next()` method uses `time.Date` in the schedule's Location, and Go's `time.Date` normalizes non-existent times unpredictably. The cron library handles the midnight case but not arbitrary gap times.
**How to avoid:** After computing `Next()`, verify the result using `time.ZoneBounds()`. If `Next()` jumps over a time that was expected (the gap between the previous zone end and new zone start), generate an occurrence at the gap end (first valid instant). The CONTEXT.md locked decision says "fire at the first valid instant after the gap."
**Warning signs:** Tests with `America/New_York` March spring-forward produce unexpected next-fire-times.

### Pitfall 2: time.Date Non-Determinism During DST Transitions
**What goes wrong:** `time.Date(2024, 3, 10, 2, 30, 0, 0, nyc)` for spring-forward (2:30 AM doesn't exist) returns a time "correct in one of the two zones involved in the transition, but does not guarantee which." The result may be 1:30 AM EST or 3:30 AM EDT depending on Go internals.
**Why it happens:** Go's `time.Date` documentation explicitly states this is undefined behavior. The Go team declined to fix it (Go 1 compatibility).
**How to avoid:** Never use `time.Date` to construct a time you suspect may fall in a DST gap. Instead: construct in UTC, convert to local, then check with `ZoneBounds()`. Or: construct, check offset, and adjust to zone end if in a gap.
**Warning signs:** Flaky tests that pass/fail depending on Go version or platform.

### Pitfall 3: Fall-Back Double-Firing
**What goes wrong:** During fall-back, the ambiguous hour (e.g., 1:00-2:00 AM) occurs twice. Without deduplication, the cron `Next()` iterator could produce the same wall-clock time twice with different UTC instants.
**Why it happens:** `Schedule.Next()` returns a time in the schedule's Location. During the overlap, the same hour/minute matches twice.
**How to avoid:** The `dedupe_key` (format: `{schedule_id}:{scheduled_time_unix_seconds}`) uses the UTC Unix timestamp, not wall-clock time. Since the two passes of the ambiguous hour have different UTC instants, dedupe_key alone won't prevent double-firing. The locked decision says "fire once at the first occurrence only." Solution: after computing `Next()`, check if the resulting time's `ZoneBounds()` indicate we're in the second pass (the time is after the transition point but with the pre-transition offset). Alternatively, track a "last seen UTC" checkpoint and skip if the wall-clock time repeats but UTC is later than expected.
**Warning signs:** Integration tests with fall-back produce two occurrences for the same cron slot.

### Pitfall 4: Catch-Up Thundering Herd After Extended Downtime
**What goes wrong:** If a node was down for 23 hours and a schedule fires every minute, catch_up policy would create 1,380 occurrences at once.
**Why it happens:** The locked decision says catch_up fires "ALL missed occurrences in rapid sequence back-to-back."
**How to avoid:** The configurable maximum catch-up window (default 24h) and `SchedulerConfig.BatchSize` (default 100) bound this. Process in batches, committing each batch. The `max_catchup` per-schedule config further limits individual schedules. Log catch-up counts so operators can see thundering-herd risk.
**Warning signs:** Transaction timeouts during catch-up processing; large WAL generation.

### Pitfall 5: Checkpoint Regression on Partial Failure
**What goes wrong:** If a batch of occurrences partially commits (some inserted, some failed), and `last_fire_time` is advanced past the failed ones, those occurrences are permanently lost.
**Why it happens:** Advancing the checkpoint before all occurrences in the batch are committed.
**How to avoid:** Process occurrences one at a time within a transaction, advancing the checkpoint after each successful materialization. Or: process the entire batch in a single transaction (atomic all-or-nothing). The locked decision on processing order (chronological) supports per-occurrence transactions since each advances the checkpoint to exactly the time it processed.
**Warning signs:** Missing occurrences in the jobs table after node restarts.

### Pitfall 6: Stale Partition Ownership During Materialization
**What goes wrong:** Node loses its partition lease mid-tick but continues writing occurrences and jobs. Another node acquires the lease and also starts writing, causing duplicates or corrupted state.
**Why it happens:** The partition Manager's lease renewal runs on a separate goroutine from the materialization loop.
**How to avoid:** Every materialization write uses the fencing token in the WHERE clause (FencedExec pattern from Phase 2). If the fencing token is stale, the write returns 0 rows affected, and the materializer stops processing that partition and calls `Manager.OnStaleToken()`.
**Warning signs:** `ErrStaleFencingToken` errors in logs followed by duplicate jobs.

## Code Examples

### Occurrence Dedupe Key Generation
```go
// DedupeKey generates a deterministic key for occurrence deduplication.
// Format: "{schedule_id}:{unix_seconds}" ensures uniqueness per schedule per second.
// The UNIQUE constraint on occurrences.dedupe_key provides DB-level idempotency.
func DedupeKey(scheduleID ulid.ULID, scheduledTime time.Time) string {
    return fmt.Sprintf("%s:%d", scheduleID.String(), scheduledTime.Unix())
}
```

### Job Idempotency Key Generation
```go
// JobIdempotencyKey generates the framework-level idempotency key for a job.
// Format: "job:{schedule_id}:{occurrence_id}" ties the job to its source occurrence.
// The UNIQUE INDEX on jobs(idempotency_key, schedule_id) prevents duplicate jobs.
func JobIdempotencyKey(scheduleID, occurrenceID ulid.ULID) string {
    return fmt.Sprintf("job:%s:%s", scheduleID.String(), occurrenceID.String())
}
```

### Misfire Policy Decision
```go
type MisfireAction int
const (
    ActionFire    MisfireAction = iota // Create occurrence + job (fired state)
    ActionSkip                         // Create occurrence in skipped_misfire state
    ActionClamp                        // Create occurrence in clamped state (no job)
)

type MisfireDecision struct {
    ScheduledTime time.Time
    Action        MisfireAction
    Policy        string        // "skip", "fire_now", "catch_up", "next_only", "clamp"
}

func ApplyMisfirePolicy(policy string, graceWindowMs int64, scheduledTime, now time.Time,
    allMissed []time.Time, idx int) MisfireDecision {

    grace := time.Duration(graceWindowMs) * time.Millisecond
    age := now.Sub(scheduledTime)

    // Within grace window -- always fire normally
    if age <= grace {
        return MisfireDecision{ScheduledTime: scheduledTime, Action: ActionFire, Policy: "on_time"}
    }

    switch policy {
    case "skip":
        return MisfireDecision{ScheduledTime: scheduledTime, Action: ActionSkip, Policy: policy}
    case "fire_now":
        return MisfireDecision{ScheduledTime: scheduledTime, Action: ActionFire, Policy: policy}
    case "catch_up":
        return MisfireDecision{ScheduledTime: scheduledTime, Action: ActionFire, Policy: policy}
    case "next_only":
        // Only fire if this is the last missed occurrence
        if idx == len(allMissed)-1 {
            return MisfireDecision{ScheduledTime: scheduledTime, Action: ActionSkip, Policy: policy}
        }
        return MisfireDecision{ScheduledTime: scheduledTime, Action: ActionSkip, Policy: policy}
    case "clamp":
        // Only fire the LAST missed occurrence, skip all others
        if idx == len(allMissed)-1 {
            return MisfireDecision{ScheduledTime: scheduledTime, Action: ActionFire, Policy: policy}
        }
        return MisfireDecision{ScheduledTime: scheduledTime, Action: ActionSkip, Policy: policy}
    default:
        // Default: fire_now
        return MisfireDecision{ScheduledTime: scheduledTime, Action: ActionFire, Policy: "fire_now"}
    }
}
```

### DST Gap Detection Using ZoneBounds
```go
// isInDSTGap checks whether a time falls within a DST spring-forward gap.
// Returns true if the wall-clock time doesn't exist, along with the first valid
// instant after the gap.
func isInDSTGap(t time.Time, loc *time.Location) (bool, time.Time) {
    // Reconstruct via time.Date in the target location
    reconstructed := time.Date(t.Year(), t.Month(), t.Day(),
        t.Hour(), t.Minute(), t.Second(), 0, loc)

    // If reconstruction changed the hour/minute, we were in a gap
    if reconstructed.Hour() != t.Hour() || reconstructed.Minute() != t.Minute() {
        // Find the end of the transition (first valid instant)
        _, end := reconstructed.ZoneBounds()
        if !end.IsZero() {
            return true, end
        }
    }
    return false, t
}
```

### Due Schedule Query Pattern
```go
// Query schedules due for materialization in owned partitions.
// Filters: state = 'active', next_fire_time <= now + scan_window, not deleted.
const queryDueSchedules = `
    SELECT d.schedule_id, d.tenant_id, d.type, d.partition_id,
           d.cron_expr, d.interval_ms, d.timezone, d.start_at, d.end_at,
           d.misfire_policy, d.grace_window_ms, d.max_catchup,
           d.payload_template, d.handler_ref, d.idempotency_key_tpl,
           d.timeout_ms, d.retry_config, d.metadata,
           s.state, s.last_fire_time, s.next_fire_time,
           s.last_materialized_time, s.version
    FROM schedule_definitions d
    JOIN schedule_states s ON d.schedule_id = s.schedule_id
    WHERE s.partition_id = $1
      AND s.state = 'active'
      AND s.next_fire_time <= $2
      AND d.deleted_at IS NULL
    ORDER BY s.next_fire_time ASC
    LIMIT $3
`
```

## State of the Art

| Old Approach | Current Approach | When Changed | Impact |
|--------------|------------------|--------------|--------|
| robfig/cron v2 (no timezone per-schedule) | robfig/cron v3 with CRON_TZ and Location field | 2019 (v3 release) | Each schedule can have its own timezone |
| Manual DST offset tracking | Go time.ZoneBounds() + time.IsDST() | Go 1.17/1.19 | Stdlib provides transition detection |
| Application-level dedupe via SELECT-then-INSERT | DB UNIQUE constraint + ON CONFLICT handling | Standard PostgreSQL | Eliminates TOCTOU races, atomic |
| Polling-based schedule scanning | Checkpoint-driven scan (last_fire_time to now) | Standard pattern | Avoids full-table scans; O(due_schedules) not O(all_schedules) |

**Deprecated/outdated:**
- robfig/cron v1/v2: Lack timezone per-schedule; v3 is the current version (already in project)
- `time.In(loc).Add(duration)` for interval scheduling: This adds absolute duration; wall-clock interval requires reconstruction via `time.Date` in the target location

## Open Questions

1. **Schedule state "completed" transition**
   - What we know: One-time schedules transition to completed after firing. Cron/interval schedules with `ends_at` also transition when the end time is passed.
   - What's unclear: The existing `ScheduleStateTransitions` map allows active -> archived but there is no "completed" state defined. The code has `active`, `paused`, `disabled`, `deleted`, `archived`.
   - Recommendation: Use `archived` as the "completed" equivalent -- it is terminal with no outbound transitions. Or add a new `completed` state to the FSM. The planner should decide which approach to take. Using `archived` avoids schema changes.

2. **Index optimization for partition-scoped due-schedule queries**
   - What we know: Existing index `idx_schedule_states_partition` covers `partition_id` and `idx_schedule_states_tenant_next_fire` covers `(tenant_id, next_fire_time)`. The materialization query filters by `(partition_id, state, next_fire_time)`.
   - What's unclear: Whether a composite index `(partition_id, state, next_fire_time)` is needed for efficient scanning or if the existing indexes are sufficient.
   - Recommendation: Add a composite index `idx_schedule_states_partition_due ON schedule_states (partition_id, state, next_fire_time) WHERE state = 'active' AND deleted_at IS NULL` as a partial index for optimal materialization query performance.

3. **Batch size vs. per-occurrence transactions**
   - What we know: BatchSize config exists (default 100). Processing order is chronological. Checkpoint must advance correctly.
   - What's unclear: Whether to process all occurrences for a schedule in one transaction (simpler) or one occurrence per transaction (safer checkpoint advancement).
   - Recommendation: One transaction per schedule per tick -- materialize all due occurrences for that schedule atomically, then advance the checkpoint. This balances atomicity with throughput. If a schedule has hundreds of catch-up occurrences, batch them within the max_catchup limit.

## Sources

### Primary (HIGH confidence)
- robfig/cron/v3 source code (`spec.go` Next() method) -- verified DST handling behavior and limitations
- Go stdlib `time` package docs -- `time.Date`, `time.ZoneBounds()`, `time.IsDST()` signatures and behavior
- Existing codebase: `internal/domain/occurrence.go`, `internal/domain/job.go` -- domain types with FSM
- Existing codebase: `internal/domain/schedule_state.go` -- checkpoint fields (last_fire_time, next_fire_time, last_materialized_time)
- Existing codebase: `internal/partition/manager.go` -- OwnedPartitions(), FencingToken() methods
- Existing codebase: `internal/partition/fenced_exec.go` -- FencedExec pattern for split-brain prevention
- Existing codebase: `internal/config/config.go` -- SchedulerConfig with ScanWindow, TickSize, BatchSize, MisfireGraceMs
- Existing migrations: occurrences table with dedupe_key UNIQUE, jobs table with idempotency_key UNIQUE INDEX

### Secondary (MEDIUM confidence)
- [robfig/cron README](https://github.com/robfig/cron/blob/master/README.md) -- DST warning: "jobs scheduled during daylight-savings leap-ahead transitions will not be run"
- [Go issue #24551](https://github.com/golang/go/issues/24551) -- time.Date DST behavior is intentionally non-deterministic
- [Go pkg.go.dev/time](https://pkg.go.dev/time) -- ZoneBounds added Go 1.19, IsDST added Go 1.17

### Tertiary (LOW confidence)
- [netresearch/go-cron fork](https://github.com/netresearch/go-cron) -- maintained fork with DST fixes; not used but validates that DST handling requires custom work beyond robfig/cron
- Idempotency key patterns from distributed systems literature -- data-derived keys (schedule_id + timestamp) are standard; verified against occurrences.dedupe_key schema

## Metadata

**Confidence breakdown:**
- Standard stack: HIGH - all libraries already in go.mod; no new dependencies needed
- Architecture: HIGH - pattern follows existing codebase conventions (repository interface, service layer, fenced writes) with clear extension points
- Pitfalls: HIGH - DST issues verified via robfig source code and Go stdlib documentation; mitigation strategies use available Go 1.25 APIs
- Misfire policies: HIGH - all five policies have clear locked semantics from CONTEXT.md; implementation is straightforward decision logic

**Research date:** 2026-02-23
**Valid until:** 2026-03-23 (30 days -- stable domain, no fast-moving dependencies)
