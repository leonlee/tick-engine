---
phase: 12-data-retention
plan: 01
subsystem: database
tags: [retention, purge, postgresql, metrics, migration]

requires:
  - phase: 09-dag-runtime-resolution
    provides: job_dependencies table and terminal job states
  - phase: 06-observability-foundation
    provides: metrics registry and AllowedLabels pattern
provides:
  - ReaperStore interface with 5 purge methods (runs, jobs, dead_letters, audit_log, dependencies)
  - PgReaperStore with batched DELETE queries using IN (SELECT ... LIMIT) pattern
  - RetentionConfig with 7 fields and sensible defaults
  - Retention metrics (RetentionRowsDeleted counter, RetentionPurgeDuration histogram)
  - Migration to drop audit_log_no_delete trigger
affects: [12-02-reaper-lifecycle]

tech-stack:
  added: []
  patterns: [batched-delete-with-limit, ttl-zero-disables, section-aware-defaults]

key-files:
  created:
    - internal/retention/reaper_store.go
    - internal/retention/reaper_store_test.go
    - internal/storage/migrations/20260227100001_drop_audit_log_delete_trigger.sql
  modified:
    - internal/config/config.go
    - internal/observability/metrics.go
    - internal/observability/metrics_test.go

key-decisions:
  - "TTL defaults only apply when entire retention section is unconfigured; explicit TTL=0 disables purging for that entity type"
  - "Batched DELETE uses IN (SELECT ... LIMIT) pattern for bounded memory and lock duration"
  - "Runs purged before jobs to respect FK constraint (runs -> jobs)"
  - "entity_type added to AllowedLabels for retention metric labeling (bounded cardinality: 5 entity types)"

patterns-established:
  - "Section-aware defaults: TTL fields only get defaults when retention section is fully unconfigured, allowing TTL=0 to mean disabled"
  - "Batched purge pattern: DELETE ... WHERE pk IN (SELECT pk ... WHERE condition LIMIT N) for bounded deletes"

requirements-completed: [RETN-01, RETN-02]

duration: 4min
completed: 2026-02-27
---

# Phase 12 Plan 01: Data Retention Foundation Summary

**ReaperStore interface with 5 batched purge methods, RetentionConfig with TTL-based entity control, audit log trigger migration, and retention Prometheus metrics**

## Performance

- **Duration:** 4 min
- **Started:** 2026-02-27T02:51:23Z
- **Completed:** 2026-02-27T02:56:00Z
- **Tasks:** 2
- **Files modified:** 6

## Accomplishments
- ReaperStore interface with 5 purge methods (PurgeTerminalRuns, PurgeTerminalJobs, PurgeDeadLetters, PurgeAuditLog, PurgeOrphanedDependencies) and PgReaperStore implementation with batched DELETE queries
- RetentionConfig struct with 7 fields (PurgeInterval, BatchSize, MaxBatchesPerCycle, BatchSleepMs, JobTTL, DeadLetterTTL, AuditLogTTL) integrated into Config with env var support
- Migration to drop audit_log_no_delete trigger, preserving update trigger for immutability
- RetentionRowsDeleted counter (by entity_type) and RetentionPurgeDuration histogram registered in observability

## Task Commits

Each task was committed atomically:

1. **Task 1: RetentionConfig, ReaperStore interface, PgReaperStore, and migration** - `9715f1a` (feat)
2. **Task 2: Retention metrics registration and ReaperStore unit tests** - `d889fd7` (feat)

## Files Created/Modified
- `internal/retention/reaper_store.go` - ReaperStore interface and PgReaperStore with 5 batched DELETE methods
- `internal/retention/reaper_store_test.go` - Interface compliance, config defaults, TTL=0 disabled, metrics registration tests
- `internal/storage/migrations/20260227100001_drop_audit_log_delete_trigger.sql` - Goose migration to drop audit_log_no_delete trigger
- `internal/config/config.go` - RetentionConfig struct, Retention field in Config, retention prefix in envCallback, section-aware defaults
- `internal/observability/metrics.go` - entity_type in AllowedLabels, RetentionRowsDeleted and RetentionPurgeDuration metrics
- `internal/observability/metrics_test.go` - RetentionRowsDeleted and RetentionPurgeDuration added to AllDefinedMetrics test

## Decisions Made
- TTL defaults only apply when entire retention section is unconfigured; explicit TTL=0 disables purging for that entity type (section-aware defaulting pattern)
- Batched DELETE uses IN (SELECT ... LIMIT) pattern for bounded memory and lock duration
- Runs purged before jobs to respect FK constraint (runs -> jobs)
- entity_type added to AllowedLabels for retention metric labeling (bounded cardinality: 5 entity types)

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 1 - Bug] Section-aware TTL defaults to support TTL=0 as disabled**
- **Found during:** Task 2 (unit tests)
- **Issue:** applyDefaults used simple `if field == 0` pattern for TTL fields, making it impossible to explicitly set TTL=0 to disable purging (zero-value ambiguity)
- **Fix:** Added retentionUnconfigured guard: TTL defaults only apply when ALL retention fields are zero (section never touched). When user configures any retention field, TTL=0 means disabled.
- **Files modified:** internal/config/config.go
- **Verification:** TestRetentionConfig_TTLZeroDisables passes; TestRetentionConfig_Defaults still passes
- **Committed in:** d889fd7 (Task 2 commit)

---

**Total deviations:** 1 auto-fixed (1 bug)
**Impact on plan:** Essential for correctness of TTL=0 semantics. No scope creep.

## Issues Encountered
None beyond the TTL defaults deviation documented above.

## User Setup Required
None - no external service configuration required.

## Next Phase Readiness
- ReaperStore interface and PgReaperStore ready for Reaper lifecycle (Plan 02)
- RetentionConfig ready for Reaper to consume TTL values and operational parameters
- Metrics ready for Reaper to record purge counts and cycle duration
- Migration queued for deployment to allow audit_log deletes

## Self-Check: PASSED

All files and commits verified:
- internal/retention/reaper_store.go: FOUND
- internal/retention/reaper_store_test.go: FOUND
- internal/storage/migrations/20260227100001_drop_audit_log_delete_trigger.sql: FOUND
- 12-01-SUMMARY.md: FOUND
- Commit 9715f1a: FOUND
- Commit d889fd7: FOUND

---
*Phase: 12-data-retention*
*Completed: 2026-02-27*
