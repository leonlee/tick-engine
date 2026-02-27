---
phase: 14-recovery-fencing-correctness
plan: 02
subsystem: database, scheduler
tags: [fencing, optimistic-concurrency, postgres, split-brain, metrics, materializer]

# Dependency graph
requires:
  - phase: 04-occurrence-materialization
    provides: "OccurrenceRepository, Materializer, OccurrenceWriter interface"
  - phase: 06-partition-leasing
    provides: "FencedExec, partition_leases table, ErrStaleFencingToken"
provides:
  - "SQL-level fencing on all materializer write operations (INSERT, UPDATE, archive)"
  - "Occurrences version column (NOT NULL DEFAULT 0) for optimistic concurrency control"
  - "ErrVersionConflict typed error in domain package"
  - "FencingStaleWrites counter metric (te_materializer_fencing_stale_writes_total)"
affects: [15-race-shutdown-fixes, 16-dispatch-accounting]

# Tech tracking
tech-stack:
  added: []
  patterns: ["SQL-level fencing via partition_leases JOIN", "Two-step fencing in transactions (SELECT EXISTS + INSERT)", "Graceful stale token handling (WARN + metric + skip)"]

key-files:
  created:
    - "internal/storage/migrations/20260227200001_add_occurrences_version.sql"
  modified:
    - "internal/domain/errors.go"
    - "internal/observability/metrics.go"
    - "internal/repository/occurrence.go"
    - "internal/scheduler/materializer.go"
    - "internal/scheduler/materializer_test.go"

key-decisions:
  - "Used two-step fencing (SELECT EXISTS + INSERT) for occurrence inserts rather than CTE approach for clarity"
  - "Used JOIN-based fencing (FROM partition_leases) for UPDATE statements (checkpoint advance, archive)"
  - "Stale fencing token handled gracefully at every write site: WARN log + metric + OnStaleToken + return nil"
  - "Pre-existing main.go wire-up error from plan 14-01 left out of scope"

patterns-established:
  - "SQL-level fencing: All materializer writes verify fencing token at SQL level, not pre-check"
  - "Fencing token propagation: Token flows from processPartition -> processSchedule -> all write methods"
  - "Graceful stale handling: Stale token is expected during rebalancing, not an error"

requirements-completed: [RECOV-02, RECOV-03]

# Metrics
duration: 6min
completed: 2026-02-27
---

# Phase 14 Plan 02: SQL-Level Fencing and Occurrence Version Column Summary

**SQL-level fencing on all materializer writes via partition_leases JOIN/SELECT, version column on occurrences table, and graceful stale-token handling with WARN logging and counter metric**

## Performance

- **Duration:** 6 min
- **Started:** 2026-02-27T09:13:05Z
- **Completed:** 2026-02-27T09:19:25Z
- **Tasks:** 2
- **Files modified:** 6

## Accomplishments
- All materializer write operations (occurrence INSERT, checkpoint UPDATE, archive UPDATE) now verify fencing token at SQL level, preventing split-brain writes from stale nodes
- Occurrences table has version column (NOT NULL DEFAULT 0) and InsertInTx writes the domain model's Version field
- ErrVersionConflict typed error added to domain package for future OCC enforcement
- FencingStaleWrites counter metric registered for dashboard visibility of rebalancing churn
- Stale fencing token detection produces WARN log + metric increment + OnStaleToken callback + graceful skip (no error propagation)
- All 12 materializer tests pass including 2 new fencing-specific tests

## Task Commits

Each task was committed atomically:

1. **Task 1: Add version column migration, ErrVersionConflict, stale_writes metric, and update occurrence repository** - `ee904a2` (feat)
2. **Task 2: Update materializer to pass fencing token through write path and handle stale writes gracefully** - `9e3552f` (feat)

## Files Created/Modified
- `internal/storage/migrations/20260227200001_add_occurrences_version.sql` - Migration adding version column to occurrences table
- `internal/domain/errors.go` - Added ErrVersionConflict sentinel error for optimistic concurrency control
- `internal/observability/metrics.go` - Added FencingStaleWrites counter metric (te_materializer_fencing_stale_writes_total)
- `internal/repository/occurrence.go` - Updated OccurrenceRepository interface and implementation: InsertInTx now verifies fencing token and writes version, AdvanceCheckpointInTx uses JOIN-based fencing
- `internal/scheduler/materializer.go` - Updated OccurrenceWriter interface, processPartition/processSchedule pass fencing token to all write calls, archiveScheduleInTx uses JOIN-based fencing, all stale token errors handled gracefully
- `internal/scheduler/materializer_test.go` - Updated all mock signatures for fencing token parameter, added TestMaterializer_StaleFencingTokenSkipsGracefully and TestMaterializer_FencingTokenPassedToWriter

## Decisions Made
- Used two-step fencing (SELECT EXISTS within tx, then INSERT) for occurrence inserts rather than CTE -- clearer intent and easier to understand without ambiguity
- Used JOIN-based fencing (UPDATE ... FROM partition_leases WHERE fencing_token = $N) for checkpoint advances and archive updates -- single atomic statement
- Stale fencing token handled gracefully at every write site (InsertInTx, AdvanceCheckpointInTx, archiveScheduleInTx) with identical pattern: WARN log + FencingStaleWrites metric + OnStaleToken callback + return nil
- The pre-existing main.go wire-up error (NewRecoveryScanner missing argument from plan 14-01) was not fixed -- out of scope per deviation rule boundary

## Deviations from Plan

None - plan executed exactly as written.

## Issues Encountered
None

## User Setup Required
None - no external service configuration required.

## Next Phase Readiness
- SQL-level fencing is complete for all materializer write paths
- Version column exists in DB for future OCC enforcement on occurrence updates
- The main.go wire-up has a pre-existing build error from plan 14-01 (NewRecoveryScanner) that needs resolution before deployment

## Self-Check: PASSED

All 6 created/modified files verified on disk. Both task commits (ee904a2, 9e3552f) verified in git log.

---
*Phase: 14-recovery-fencing-correctness*
*Completed: 2026-02-27*
