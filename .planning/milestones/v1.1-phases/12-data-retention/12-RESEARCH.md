# Phase 12: Data Retention - Research

**Researched:** 2026-02-27
**Domain:** Background data purge / TTL-based retention in PostgreSQL
**Confidence:** HIGH

<user_constraints>
## User Constraints (from CONTEXT.md)

### Locked Decisions
- Fixed interval ticker on a goroutine (default: every 1 hour)
- Only the engine instance holding a dedicated "reaper" lease runs purges (reuse partition lease infrastructure)
- Wait for the first interval to elapse before running — do not purge immediately on startup
- Purge interval is configurable via engine config
- Fixed batch size (e.g., 1000 rows per batch)
- Short sleep between batches (e.g., 100ms) to give active queries breathing room
- Cap at N batches per purge cycle to prevent a single cycle from running too long — remaining work caught next cycle
- Hard delete directly (DELETE FROM) — no soft-delete phase. Data is already past TTL.
- TTLs live in the engine config struct alongside other settings (changed at startup via config/env)
- Three independently configurable TTL categories:
  - Jobs/runs: default 30 days
  - Dead-letter entries: default 90 days
  - Audit log entries: default 365 days
- TTL=0 means "never delete" (disables retention for that type)
- Purge interval and batch size are also configurable in the same config struct
- Emit rows_deleted counter (labeled by entity type) and purge_duration histogram — fits Phase 6 observability foundation
- Summary log per purge cycle (one line: "purged N jobs, N dead-letter, N audit entries"), not per-batch logging
- No dry-run mode needed — data is past TTL, metrics + logs provide sufficient visibility
- TTL is the contract — history API already respects TTL boundaries and won't serve data older than the retention window
- No special coordination or locking between reaper and history API

### Claude's Discretion
- Exact default batch size and batch cap numbers
- Sleep duration between batches
- Reaper lease name and acquisition strategy
- Internal error handling and retry behavior within a purge cycle

### Deferred Ideas (OUT OF SCOPE)
None — discussion stayed within phase scope
</user_constraints>

<phase_requirements>
## Phase Requirements

| ID | Description | Research Support |
|----|-------------|-----------------|
| RETN-01 | Background process deletes completed jobs/runs older than configurable TTL (default 30 days) in batches | Reaper goroutine with ticker, batched DELETE queries, lease-based leader election, RetentionConfig in config struct |
| RETN-02 | Dead-letter entries retained 90 days, audit log 365 days, with separate configurable TTLs | Three independent TTL fields in RetentionConfig, separate purge queries per entity type, TTL=0 disables |
</phase_requirements>

## Summary

This phase adds a background "reaper" process that purges old data from four tables: `jobs`, `runs`, `dead_letters`, and `audit_log`. The reaper runs on a single engine instance at a time, elected via the existing partition lease infrastructure (acquiring a dedicated "reaper" resource lease). It executes on a configurable interval (default 1 hour), deleting rows older than their respective TTLs in fixed-size batches with throttling between batches.

The implementation is straightforward because the codebase already has all the necessary infrastructure: the lease system for leader election, the config pattern for adding new sections, the observability framework for metrics, and the background goroutine pattern (see `dag/sweep.go`) for lifecycle management. The main complexity is the FK constraint between `runs` and `jobs` (runs must be deleted before their parent jobs) and the immutability trigger on `audit_log` (which must be dropped or bypassed for retention deletes).

**Primary recommendation:** Create a new `internal/retention` package with a `Reaper` struct following the `dag/sweep.go` lifecycle pattern. Add a `[retention]` config section. Acquire a "reaper" resource lease via the existing `LeaseStore`. Delete in order: runs first (FK child), then jobs, then dead_letters, then audit_log (after disabling the immutability trigger for retention deletes).

## Standard Stack

### Core
| Library | Version | Purpose | Why Standard |
|---------|---------|---------|--------------|
| `jackc/pgx/v5` | v5.8.0 | PostgreSQL queries for batch DELETE | Already used throughout the project for all DB operations |
| `prometheus/client_golang` | v1.21.1 | Metrics (counter, histogram) | Already used by Phase 6 observability foundation |
| `log/slog` | stdlib | Structured logging | Project standard (context-based correlation pattern) |
| `time` | stdlib | Ticker for purge interval, TTL calculations | Standard Go time management |

### Supporting
| Library | Version | Purpose | When to Use |
|---------|---------|---------|-------------|
| `knadh/koanf/v2` | v2.3.2 | Config loading with env overrides | Already used; add `[retention]` section |

### Alternatives Considered
| Instead of | Could Use | Tradeoff |
|------------|-----------|----------|
| Custom lease-based leader election | pg_advisory_lock | Would work but lease infrastructure is already built and battle-tested in this codebase |
| Batched DELETE with LIMIT | Single large DELETE | Single large DELETE blocks WAL, causes table bloat, and interferes with active queries |
| Background goroutine | pg_cron extension | pg_cron adds operational dependency; Go goroutine keeps it in-process and testable |

## Architecture Patterns

### Recommended Project Structure
```
internal/
├── retention/
│   ├── reaper.go          # Reaper struct, lifecycle (Start/Stop), purge loop
│   └── reaper_test.go     # Unit tests with mock store interface
```

### Pattern 1: Reaper Lifecycle (follows dag/sweep.go pattern)
**What:** A background goroutine with a ticker that runs purge cycles, managed via context cancellation.
**When to use:** This is the project's established pattern for periodic background work.
**Example:**
```go
// Reaper performs periodic data retention purges.
type Reaper struct {
    store     ReaperStore
    leaseAcq  LeaseAcquirer
    cfg       ReaperConfig
    logger    *slog.Logger
}

// Run blocks until ctx is cancelled. Acquires reaper lease before purging.
func (r *Reaper) Run(ctx context.Context) {
    ticker := time.NewTicker(r.cfg.PurgeInterval)
    defer ticker.Stop()

    for {
        select {
        case <-ctx.Done():
            return
        case <-ticker.C:
            r.tryPurge(ctx)
        }
    }
}
```

### Pattern 2: Lease-Based Leader Election
**What:** Only one engine instance purges at a time. The reaper acquires a dedicated lease resource (resource_type="reaper", resource_id="data-retention") before each purge cycle.
**When to use:** Every purge cycle — acquire lease, purge, release is optional (lease expires naturally).
**Example:**
```go
func (r *Reaper) tryPurge(ctx context.Context) {
    // Attempt to acquire reaper lease. If another node holds it, skip this cycle.
    _, err := r.leaseAcq.Acquire(ctx, reaperPartitionID, r.nodeID, r.cfg.LeaseTTL)
    if errors.Is(err, partition.ErrLeaseHeldByOther) {
        return // Another node is the reaper this cycle
    }
    if err != nil {
        r.logger.Error("reaper lease acquire failed", "error", err)
        return
    }
    r.purge(ctx)
}
```

**Important:** The existing `LeaseStore.Acquire` uses resource_type + resource_id as the unique constraint. The reaper should use a dedicated resource_type (e.g., "reaper") or repurpose the existing "partition" type with a special resource_id. Since the lease table uses `UNIQUE (resource_type, resource_id)`, using resource_type="reaper" and resource_id="data-retention" cleanly separates reaper leases from partition leases.

However, the current `LeaseStore.Acquire` hardcodes `resource_type = 'partition'` and `resource_id = fmt.Sprintf("partition-%d", partitionID)`. The reaper needs either:
1. A new method on LeaseStore that accepts arbitrary resource_type/resource_id, OR
2. A separate minimal "acquire" function that operates directly on the leases table

**Recommendation:** Add an `AcquireNamed(ctx, resourceType, resourceID, holderID, ttl)` method to `LeaseStore`. This keeps the lease infrastructure centralized and is a small, clean extension.

### Pattern 3: Batched DELETE with Throttling
**What:** Delete rows in fixed-size batches with a sleep between batches to avoid locking/WAL pressure.
**When to use:** All retention purges.
**Example:**
```go
// purgeBatch deletes up to batchSize rows from the target table older than cutoff.
// Returns the number of rows deleted.
func (r *Reaper) purgeBatch(ctx context.Context, query string, cutoff time.Time, batchSize int) (int64, error) {
    tag, err := r.store.Exec(ctx, query, cutoff, batchSize)
    if err != nil {
        return 0, err
    }
    return tag.RowsAffected(), nil
}
```

SQL pattern for each entity:
```sql
-- Runs (must delete before jobs due to FK)
DELETE FROM runs WHERE run_id IN (
    SELECT run_id FROM runs
    WHERE created_at < $1
    AND schedule_id IN (
        SELECT schedule_id FROM jobs
        WHERE state IN ('succeeded','failed','cancelled','timed_out','dead_lettered','skipped','dep_failed')
        AND updated_at < $1
    )
    LIMIT $2
)

-- Jobs (after runs are purged)
DELETE FROM jobs WHERE ctid IN (
    SELECT ctid FROM jobs
    WHERE state IN ('succeeded','failed','cancelled','timed_out','dead_lettered','skipped','dep_failed')
    AND updated_at < $1
    LIMIT $2
)

-- Dead letters
DELETE FROM dead_letters WHERE dead_letter_id IN (
    SELECT dead_letter_id FROM dead_letters
    WHERE created_at < $1
    LIMIT $2
)

-- Audit log (after disabling trigger)
DELETE FROM audit_log WHERE audit_id IN (
    SELECT audit_id FROM audit_log
    WHERE created_at < $1
    LIMIT $2
)
```

### Pattern 4: Audit Log Immutability Trigger Handling
**What:** The `audit_log` table has `BEFORE DELETE` and `BEFORE UPDATE` triggers that raise exceptions. The reaper must bypass these for retention deletes.
**When to use:** Audit log purge only.

**Options (Claude's Discretion):**
1. **Migration to add a retention bypass** — Add a new migration that replaces the delete trigger with one that checks a session variable (e.g., `current_setting('app.retention_purge', true) = 'true'`). The reaper sets this session variable before deleting.
2. **Migration to remove the delete trigger entirely** — The trigger prevents accidental manual deletes, but the reaper is an intentional, audited process. Remove the `audit_log_no_delete` trigger via migration, keeping only `audit_log_no_update`.
3. **Use `ALTER TABLE ... DISABLE TRIGGER` per purge cycle** — Requires superuser or table owner privileges; fragile in production.

**Recommendation:** Option 2 (remove the delete trigger via migration). The trigger was protection against accidental manual deletes. The reaper is a controlled, metrics-tracked, code-reviewed process. Keeping the update trigger preserves immutability for modifications. This is the simplest approach with the least runtime complexity.

### Anti-Patterns to Avoid
- **Deleting all expired data in one shot:** A single `DELETE FROM jobs WHERE updated_at < cutoff` on a large table causes massive WAL writes, table bloat, and blocks concurrent queries. Always batch with LIMIT.
- **Deleting jobs before their runs:** The FK constraint `runs(job_id, schedule_id) REFERENCES jobs(job_id, schedule_id)` will cause constraint violations. Always purge runs first.
- **Using DELETE ... JOIN on hash-partitioned tables:** PostgreSQL hash partitions may not efficiently handle cross-partition joins in DELETE. Use subquery with `ctid` or `IN (SELECT pk ...)` pattern.
- **Purging non-terminal jobs:** Only purge jobs in terminal states (succeeded, failed, cancelled, timed_out, dead_lettered, skipped, dep_failed). Never purge queued, running, paused, or pending_deps jobs.
- **Forgetting job_dependencies cleanup:** The `job_dependencies` table references job IDs (no FK). Orphaned dependency rows should be cleaned up when jobs are purged, or at minimum in a separate cleanup pass.

## Don't Hand-Roll

| Problem | Don't Build | Use Instead | Why |
|---------|-------------|-------------|-----|
| Leader election | Custom locking protocol | Existing `LeaseStore` with `AcquireNamed` | Already battle-tested, uses fencing tokens, handles expiry |
| Config loading | Manual env parsing | koanf `[retention]` section | Project standard, supports TOML + env override |
| Metrics registration | Custom counters | prometheus.CounterVec / HistogramVec with observability.Registry | Must pass label allowlist validation |
| Background lifecycle | Manual goroutine management | Context cancellation + ticker pattern (dag/sweep.go) | Project-established pattern, clean shutdown |

**Key insight:** Every piece of infrastructure needed for data retention already exists in this codebase. The reaper is essentially a composition of existing patterns (lease acquisition, batched queries, ticker goroutine, metrics emission).

## Common Pitfalls

### Pitfall 1: FK Violation on Job Deletion
**What goes wrong:** Deleting jobs fails with FK constraint violation because child runs still reference them.
**Why it happens:** The `runs` table has `FOREIGN KEY (job_id, schedule_id) REFERENCES jobs(job_id, schedule_id)`.
**How to avoid:** Always purge runs before jobs in each cycle. Delete runs for terminal-state jobs first, then delete the jobs.
**Warning signs:** `violates foreign key constraint "runs_job_id_schedule_id_fkey"` error in logs.

### Pitfall 2: Audit Log Trigger Blocking Deletes
**What goes wrong:** `DELETE FROM audit_log` raises "audit_log is immutable: DELETE operations are not permitted".
**Why it happens:** The `prevent_audit_modification()` trigger on `audit_log` blocks all DELETE operations.
**How to avoid:** Add a migration to remove the `audit_log_no_delete` trigger (keep `audit_log_no_update`). Or modify the trigger to check a session variable for retention bypass.
**Warning signs:** Trigger exception in PostgreSQL logs during purge cycle.

### Pitfall 3: Hash-Partitioned Table DELETE Performance
**What goes wrong:** `DELETE FROM jobs WHERE updated_at < $1 LIMIT $2` scans all 16 hash partitions sequentially.
**Why it happens:** The `jobs` table is `PARTITION BY HASH (schedule_id)` with 16 partitions. A DELETE without a `schedule_id` predicate must scan all partitions.
**How to avoid:** Use a subquery pattern: `DELETE FROM jobs WHERE ctid IN (SELECT ctid FROM jobs WHERE ... LIMIT $2)`. This is acceptable for retention (not a hot path). The `idx_jobs_tenant_state_time` index or a dedicated retention index on `(state, updated_at)` can help. Alternatively, accept cross-partition scan since retention runs infrequently (hourly) with small batches.
**Warning signs:** Slow purge batches, high sequential scan time in `pg_stat_user_tables`.

### Pitfall 4: Orphaned job_dependencies Rows
**What goes wrong:** After purging jobs, the `job_dependencies` table accumulates orphaned rows that reference deleted job IDs.
**Why it happens:** `job_dependencies` has no FK to `jobs` (per Phase 9 decision: "No FKs from job_dependencies to jobs").
**How to avoid:** Include a cleanup pass for `job_dependencies` where both upstream and downstream jobs no longer exist. Or add a TTL-based cleanup (delete dependency rows older than jobs TTL + buffer).
**Warning signs:** Unbounded growth of `job_dependencies` table over time.

### Pitfall 5: Reaper Lease Starvation
**What goes wrong:** No node ever acquires the reaper lease, or one node holds it permanently.
**Why it happens:** If the lease TTL is too short (less than purge cycle duration), the lease expires mid-purge and another node starts a concurrent purge. If too long, a crashed node blocks purging until lease expires.
**How to avoid:** Set lease TTL generously (e.g., 2x purge interval = 2 hours). The lease auto-expires on node crash, and the same node can re-acquire on next cycle. Do NOT renew the reaper lease during purge — let it expire naturally and re-acquire next cycle.
**Warning signs:** Multiple nodes purging simultaneously, or prolonged periods with no purge activity visible in metrics.

### Pitfall 6: AllowedLabels Enforcement
**What goes wrong:** New metrics with unlisted labels panic at registration time.
**Why it happens:** The observability.Registry validates all label names against AllowedLabels.
**How to avoid:** The `entity_type` label needed for `te_retention_rows_deleted_total` is NOT currently in AllowedLabels. Either add it, or use an existing label. Since the values are a small, fixed set (jobs, runs, dead_letters, audit_log), a new label like `"entity_type"` is fine — just add it to AllowedLabels in metrics.go.
**Warning signs:** Panic on startup when RegisterMetrics is called.

## Code Examples

### RetentionConfig Struct
```go
// RetentionConfig holds data retention settings.
type RetentionConfig struct {
    PurgeInterval      time.Duration `koanf:"purge_interval"`       // Default: 1h
    BatchSize          int           `koanf:"batch_size"`           // Default: 1000
    MaxBatchesPerCycle int           `koanf:"max_batches_per_cycle"` // Default: 50
    BatchSleepMs       int           `koanf:"batch_sleep_ms"`       // Default: 100
    JobTTL             time.Duration `koanf:"job_ttl"`              // Default: 720h (30 days). 0 = never delete.
    DeadLetterTTL      time.Duration `koanf:"dead_letter_ttl"`      // Default: 2160h (90 days). 0 = never delete.
    AuditLogTTL        time.Duration `koanf:"audit_log_ttl"`        // Default: 8760h (365 days). 0 = never delete.
}
```

### ReaperStore Interface
```go
// ReaperStore abstracts the database operations needed by the Reaper.
type ReaperStore interface {
    // PurgeTerminalRuns deletes runs belonging to terminal-state jobs older than cutoff.
    PurgeTerminalRuns(ctx context.Context, cutoff time.Time, limit int) (int64, error)
    // PurgeTerminalJobs deletes terminal-state jobs older than cutoff.
    PurgeTerminalJobs(ctx context.Context, cutoff time.Time, limit int) (int64, error)
    // PurgeDeadLetters deletes dead_letter entries older than cutoff.
    PurgeDeadLetters(ctx context.Context, cutoff time.Time, limit int) (int64, error)
    // PurgeAuditLog deletes audit_log entries older than cutoff.
    PurgeAuditLog(ctx context.Context, cutoff time.Time, limit int) (int64, error)
    // PurgeOrphanedDependencies deletes job_dependencies rows where both jobs are gone.
    PurgeOrphanedDependencies(ctx context.Context, cutoff time.Time, limit int) (int64, error)
}
```

### Metrics Registration
```go
var (
    // RetentionRowsDeleted counts rows deleted by the retention reaper, labeled by entity type.
    RetentionRowsDeleted = prometheus.NewCounterVec(prometheus.CounterOpts{
        Name: "te_retention_rows_deleted_total",
        Help: "Total rows deleted by the retention reaper",
    }, []string{"entity_type"})

    // RetentionPurgeDuration tracks duration of each purge cycle in seconds.
    RetentionPurgeDuration = prometheus.NewHistogram(prometheus.HistogramOpts{
        Name:    "te_retention_purge_duration_seconds",
        Help:    "Duration of retention purge cycles",
        Buckets: []float64{0.1, 0.5, 1, 5, 10, 30, 60, 120, 300},
    })
)
```

Note: `"entity_type"` must be added to `AllowedLabels` in `metrics.go`.

### Purge SQL for Terminal Jobs (ctid pattern for hash-partitioned tables)
```sql
-- Delete runs for terminal jobs older than cutoff
DELETE FROM runs WHERE (run_id, schedule_id) IN (
    SELECT r.run_id, r.schedule_id
    FROM runs r
    INNER JOIN jobs j ON r.job_id = j.job_id AND r.schedule_id = j.schedule_id
    WHERE j.state IN ('succeeded','failed','cancelled','timed_out','dead_lettered','skipped','dep_failed')
    AND j.updated_at < $1
    LIMIT $2
)

-- Delete terminal jobs older than cutoff
DELETE FROM jobs WHERE (job_id, schedule_id) IN (
    SELECT job_id, schedule_id FROM jobs
    WHERE state IN ('succeeded','failed','cancelled','timed_out','dead_lettered','skipped','dep_failed')
    AND updated_at < $1
    LIMIT $2
)
```

### Main.go Wiring Pattern
```go
// In main.go, after lease manager and before HTTP server:
reaper := retention.NewReaper(retention.ReaperConfig{
    PurgeInterval:      cfg.Retention.PurgeInterval,
    BatchSize:          cfg.Retention.BatchSize,
    MaxBatchesPerCycle: cfg.Retention.MaxBatchesPerCycle,
    BatchSleepMs:       cfg.Retention.BatchSleepMs,
    JobTTL:             cfg.Retention.JobTTL,
    DeadLetterTTL:      cfg.Retention.DeadLetterTTL,
    AuditLogTTL:        cfg.Retention.AuditLogTTL,
    NodeID:             cfg.Cluster.NodeID,
    LeaseTTL:           cfg.Lease.TTL, // Reuse lease TTL or separate
}, reaperStore, leaseStore, logger)

reaperCtx, cancelReaper := context.WithCancel(ctx)
go reaper.Run(reaperCtx)

// In shutdown sequence (after materializer, before lease manager):
cancelReaper()
logger.Info("retention reaper stopped")
```

## State of the Art

| Old Approach | Current Approach | When Changed | Impact |
|--------------|------------------|--------------|--------|
| pg_cron for scheduled deletes | In-process Go goroutine | Project design decision | No external dependency, testable, co-located with lease system |
| Soft-delete with later vacuum | Hard DELETE (user decision) | CONTEXT.md Phase 12 | Simpler, no tombstone overhead, data is past TTL |
| Single large DELETE | Batched DELETE with LIMIT + sleep | Industry standard | Prevents WAL bloat, reduces lock contention |
| Table partitioning (pg_partman) | Row-level DELETE | Deferred to RETN-04 (v1.2) | Row-level DELETE sufficient at current scale; partition-drop is for high volume |

## Open Questions

1. **Optimal batch size and max batches per cycle**
   - What we know: User wants fixed batch (e.g., 1000) with a cap on batches per cycle.
   - What's unclear: Exact numbers depend on table sizes and IO capacity. 1000 rows/batch and 50 batches/cycle (50K rows/hour) is a reasonable default.
   - Recommendation: Default batch_size=1000, max_batches_per_cycle=50, batch_sleep_ms=100. These are all configurable.

2. **Reaper lease TTL vs purge duration**
   - What we know: Purge cycle could run for seconds to minutes depending on data volume.
   - What's unclear: Should the reaper hold the lease for the entire purge duration?
   - Recommendation: Acquire lease at the start of each cycle with TTL = purge_interval (1h). This gives ample time for the purge to complete. If the node crashes, the lease expires naturally and another node picks up. No need to renew mid-cycle since max_batches caps cycle duration.

3. **Retention index on jobs table**
   - What we know: `idx_jobs_tenant_state_time` exists on `(tenant_id, state, scheduled_time)`. Retention queries filter on `(state, updated_at)` without tenant scope.
   - What's unclear: Whether a dedicated partial index `ON jobs (updated_at) WHERE state IN (...)` would be worthwhile.
   - Recommendation: Start without a dedicated index. The batch size is small (1000), frequency is low (hourly), and a sequential scan of 1000 rows from a partial index is fast. Add a migration with a partial index only if purge performance is measured as problematic.

4. **job_dependencies cleanup strategy**
   - What we know: No FK from job_dependencies to jobs. Rows will become orphaned as jobs are deleted.
   - What's unclear: The simplest approach — should we clean up based on `created_at` with the same job TTL?
   - Recommendation: Add a `PurgeOrphanedDependencies` pass using `created_at < cutoff` with the same TTL as jobs. This is simpler than checking both sides of the dependency for existence.

## Sources

### Primary (HIGH confidence)
- Project codebase analysis — all findings verified by reading actual source code
- `internal/storage/migrations/` — schema structure, FK constraints, triggers
- `internal/partition/lease_store.go` — existing lease infrastructure
- `internal/config/config.go` — config pattern with koanf
- `internal/observability/metrics.go` — metrics registration and label allowlist
- `internal/dag/sweep.go` — established background goroutine pattern
- `cmd/tick-engine/main.go` — wiring and shutdown sequence

### Secondary (MEDIUM confidence)
- PostgreSQL documentation on DELETE with LIMIT on hash-partitioned tables — standard behavior
- pgx v5 documentation on Exec and RowsAffected — standard API

## Metadata

**Confidence breakdown:**
- Standard stack: HIGH - all libraries already in use, no new dependencies needed
- Architecture: HIGH - follows established codebase patterns (dag/sweep.go, lease_store.go, config.go)
- Pitfalls: HIGH - FK constraints and triggers verified from actual migration files
- Delete ordering: HIGH - verified from schema FK relationships

**Research date:** 2026-02-27
**Valid until:** 2026-03-27 (stable domain, no external dependencies)
