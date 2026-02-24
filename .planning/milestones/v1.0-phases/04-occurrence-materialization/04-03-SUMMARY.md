---
phase: 04-occurrence-materialization
plan: 03
subsystem: scheduler
tags: [materializer, ticker, misfire, occurrence, job, transaction, lifecycle]

# Dependency graph
requires:
  - phase: 04-occurrence-materialization
    plan: 01
    provides: "ComputeOccurrences, ApplyMisfirePolicy pure functions for occurrence computation and misfire decisions"
  - phase: 04-occurrence-materialization
    plan: 02
    provides: "OccurrenceRepository (InsertInTx, QueryDueSchedules, AdvanceCheckpointInTx), JobRepository (InsertInTx), DedupeKey/JobIdempotencyKey"
  - phase: 02-partition-lease-infrastructure
    provides: "Partition Manager with OwnedPartitions, FencingToken, OnStaleToken for partition ownership"
provides:
  - "Materializer service composing occurrence computation, misfire policy, and repositories into a ticker-driven loop"
  - "TxBeginner interface for testable transaction management"
  - "Atomic per-schedule transaction: occurrence insert + job insert + checkpoint advance"
  - "One-time and ends_at schedule archival within materialization transaction"
  - "main.go lifecycle with correct shutdown order: HTTP -> Materializer -> Lease Manager -> Raft -> Pools"
affects: [05-job-execution, 06-time-wheel]

# Tech tracking
tech-stack:
  added: []
  patterns: ["TxBeginner interface for mock-friendly transaction creation", "Ticker-driven service with Run/Stop lifecycle", "Per-schedule atomic transaction for occurrence+job materialization", "Structured misfire logging with slog.Info/Warn"]

key-files:
  created:
    - internal/scheduler/materializer.go
    - internal/scheduler/materializer_test.go
  modified:
    - cmd/tick-engine/main.go

key-decisions:
  - "TxBeginner interface abstracts pgxpool.Pool.Begin for testability -- mock returns mock pgx.Tx"
  - "OccurrenceRepository satisfies both ScheduleQuerier and OccurrenceWriter interfaces -- single repo passed twice to NewMaterializer"
  - "Materializer stopped before lease manager in shutdown sequence -- materializer writes depend on lease ownership"

patterns-established:
  - "Ticker-driven service pattern: Run(ctx) blocks on ticker/ctx/stop, Stop() closes channel + waits for done"
  - "Mock pgx.Tx with function-field Exec for tests needing archive SQL verification"
  - "Per-schedule atomic transaction: begin -> insert occurrences -> insert jobs -> archive if needed -> advance checkpoint -> commit"

requirements-completed: [SCHED-04, SCHED-06, EXEC-06]

# Metrics
duration: 5min
completed: 2026-02-23
---

# Phase 04 Plan 03: Materializer Service and Lifecycle Wiring Summary

**Ticker-driven Materializer composing occurrence computation, misfire policy, and atomic transactional writes with main.go lifecycle integration**

## Performance

- **Duration:** 5 min
- **Started:** 2026-02-23T14:30:42Z
- **Completed:** 2026-02-23T14:35:56Z
- **Tasks:** 3
- **Files modified:** 3

## Accomplishments
- Materializer service with ticker-driven Run loop processing all owned partitions each tick, composing ComputeOccurrences, ApplyMisfirePolicy, and repository layer
- Per-schedule atomic transaction: occurrence computation -> misfire policy -> occurrence+job inserts (with dedupe) -> one-time/ends_at archival -> checkpoint advance -> commit
- 9 unit tests with mock dependencies covering: no partitions, no schedules, basic cron materialization, misfire skip, misfire clamp, duplicate handling, one-time completion, stale partition, clean stop
- main.go lifecycle wiring with correct shutdown order: HTTP -> Materializer -> Lease Manager -> Raft -> Pools

## Task Commits

Each task was committed atomically:

1. **Task 1: Implement Materializer service with ticker-driven loop** - `91b9ac2` (feat)
2. **Task 2: Write Materializer unit tests with mock dependencies** - `e819d95` (test)
3. **Task 3: Wire Materializer into main.go startup/shutdown** - `fe58c93` (feat)

## Files Created/Modified
- `internal/scheduler/materializer.go` - Materializer service with Run/Stop lifecycle, processPartition, processSchedule, archiveScheduleInTx, structured misfire logging
- `internal/scheduler/materializer_test.go` - 9 unit tests with mock PartitionOwner, ScheduleQuerier, OccurrenceWriter, JobWriter, TxBeginner, and pgx.Tx
- `cmd/tick-engine/main.go` - Materializer creation from config, goroutine startup, shutdown before lease manager

## Decisions Made
- **TxBeginner interface for testability:** Rather than coupling Materializer directly to pgxpool.Pool, extracted a TxBeginner interface with a single Begin method. This allows injecting mock transactions in tests without a real database. pgxpool.Pool satisfies TxBeginner naturally.
- **Single OccurrenceRepository satisfies two interfaces:** The OccurrenceRepository interface has QueryDueSchedules (ScheduleQuerier), InsertInTx, and AdvanceCheckpointInTx (OccurrenceWriter). In main.go, occRepo is passed as both the querier and occurrence writer arguments.
- **Materializer stopped before lease manager:** Materializer writes depend on partition ownership. Stopping it first ensures no writes are attempted after leases are released, preventing stale token errors during shutdown.

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 1 - Bug] Fixed misfire test timing: hourly cron instead of per-minute**
- **Found during:** Task 2 (unit tests)
- **Issue:** MisfireSkip and StructuredMisfireLogging tests used `* * * * *` (every minute) cron with -5min window, but the last occurrence fell within the 60s grace window and got classified as "on_time" instead of the expected policy-specific state.
- **Fix:** Changed to `0 * * * *` (hourly) cron with wider time windows so all occurrences are clearly outside the 60s default grace window.
- **Files modified:** internal/scheduler/materializer_test.go
- **Verification:** All 9 materializer tests pass
- **Committed in:** e819d95 (Task 2 commit)

---

**Total deviations:** 1 auto-fixed (1 bug in test data)
**Impact on plan:** Essential for test correctness. No scope creep.

## Issues Encountered
None -- implementation followed the plan closely with well-defined interfaces from Plans 01 and 02.

## User Setup Required
None - no external service configuration required.

## Next Phase Readiness
- Phase 04 (Occurrence Materialization) is now complete: algorithms (Plan 01), repositories (Plan 02), and materializer service (Plan 03)
- Materializer is production-wired in main.go and will begin materializing occurrences on startup
- Ready for Phase 05 (Job Execution): jobs are created in "queued" state with idempotency keys, ready for claim/execute/complete lifecycle
- The JobRepository.InsertInTx from Plan 02 provides the materialization subset; Phase 05 will add execution operations (claim, complete, fail, retry)

## Self-Check: PASSED

All created files verified on disk. All commit hashes verified in git log.

---
*Phase: 04-occurrence-materialization*
*Completed: 2026-02-23*
