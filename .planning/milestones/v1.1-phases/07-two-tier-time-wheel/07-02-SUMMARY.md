---
phase: 07-two-tier-time-wheel
plan: 02
subsystem: scheduler
tags: [promotion, postgres, pgx, slog, time-wheel, dispatch]

# Dependency graph
requires:
  - phase: 04-materialization-pipeline
    provides: "Job creation in DB with queued state and idx_jobs_partition_queued index"
  - phase: 06-observability-foundation
    provides: "WithCorrelation/LogFromContext logging pattern, metric registration pattern"
provides:
  - "PromotionRepository with QueryUpcomingJobs, IsScheduleActive, SkipJob DB methods"
  - "Promoter goroutine with event-driven + poll fallback promotion pipeline"
  - "ScheduleStateChecker and JobSkipper interfaces for dispatch-time re-check"
  - "PromotionEntry struct for DB-to-wheel data transfer"
  - "JobStateSkipped domain constant and queued->skipped FSM transition"
affects: [07-03-wheelmanager, 08-websocket-dispatch]

# Tech tracking
tech-stack:
  added: []
  patterns: ["Event-driven + periodic fallback goroutine pattern", "Interface-based dependency inversion between scheduler and repository"]

key-files:
  created:
    - "internal/repository/promotion.go"
    - "internal/repository/promotion_test.go"
    - "internal/scheduler/promoter.go"
    - "internal/scheduler/promoter_test.go"
    - "internal/scheduler/statecheck.go"
    - "internal/scheduler/statecheck_test.go"
  modified:
    - "internal/domain/job.go"

key-decisions:
  - "PromotionEntry defined in repository package (not scheduler) to avoid circular imports, following existing DueSchedule pattern"
  - "Promoter returns PromotionEntry slices via Promote() rather than directly adding to wheel, decoupling from TimeWheel for Plan 03 integration"
  - "ScheduleStateChecker and JobSkipper interfaces defined in scheduler package for dependency inversion"
  - "JobStateSkipped added as terminal state with queued->skipped FSM transition for dispatch-time skip tracking"

patterns-established:
  - "Event-driven + poll fallback: Promoter.Run uses notifyCh + ticker.C select for dual-trigger promotion"
  - "Non-blocking notify: Promoter.Notify uses buffered channel with default case drop"

requirements-completed: [TWHL-02, TWHL-03]

# Metrics
duration: 4min
completed: 2026-02-25
---

# Phase 7 Plan 2: Promotion Pipeline Summary

**DB-to-wheel promotion pipeline with PromotionRepository (3 DB methods), Promoter goroutine (event-driven + poll), and ScheduleStateChecker/JobSkipper interfaces for dispatch-time re-check**

## Performance

- **Duration:** 4 min
- **Started:** 2026-02-25T07:22:30Z
- **Completed:** 2026-02-25T07:27:02Z
- **Tasks:** 2
- **Files modified:** 7

## Accomplishments
- PromotionRepository with 3 methods: QueryUpcomingJobs (indexed partition-scoped query), IsScheduleActive (PK lookup), SkipJob (queued->skipped transition)
- Promoter goroutine with event-driven notification and periodic poll fallback for DB-to-wheel promotion
- ScheduleStateChecker and JobSkipper interfaces for mandatory dispatch-time schedule state verification
- JobStateSkipped added to domain FSM for queryable skip tracking (not silently dropped)

## Task Commits

Each task was committed atomically:

1. **Task 1: PromotionRepository with DB queries** - `c31432b` (feat)
2. **Task 2: Promoter and ScheduleStateChecker with tests** - `00f54d6` (feat)

_Note: TDD approach -- tests written first, then implementation._

## Files Created/Modified
- `internal/repository/promotion.go` - PromotionRepository with QueryUpcomingJobs, IsScheduleActive, SkipJob
- `internal/repository/promotion_test.go` - Unit tests (struct validation, construction) + integration test stubs (DB required)
- `internal/scheduler/promoter.go` - Promoter goroutine with event-driven + poll fallback promotion pipeline
- `internal/scheduler/promoter_test.go` - Tests for Promote, Run (initial/notify/poll), Notify non-blocking
- `internal/scheduler/statecheck.go` - ScheduleStateChecker and JobSkipper interface definitions
- `internal/scheduler/statecheck_test.go` - Interface satisfaction and mock behavior tests
- `internal/domain/job.go` - Added JobStateSkipped constant and queued->skipped transition

## Decisions Made
- PromotionEntry lives in repository package (not scheduler) to avoid circular imports, mirroring the existing DueSchedule pattern
- Promoter returns PromotionEntry slices via Promote() -- does NOT directly add to wheel. WheelManager (Plan 03) converts and inserts
- ScheduleStateChecker and JobSkipper interfaces defined in scheduler package for dependency inversion (repository implements them)
- IsScheduleActive returns false (not error) when schedule_id not found in schedule_states -- safe default for deleted schedules

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 2 - Missing Critical] Added JobStateSkipped to domain FSM**
- **Found during:** Task 1 (PromotionRepository)
- **Issue:** SkipJob sets state='skipped' in DB but domain package had no JobStateSkipped constant or valid transition
- **Fix:** Added JobStateSkipped constant and queued->skipped transition to JobTransitions map
- **Files modified:** internal/domain/job.go
- **Verification:** Domain tests pass, go vet clean
- **Committed in:** c31432b (Task 1 commit)

---

**Total deviations:** 1 auto-fixed (1 missing critical)
**Impact on plan:** Essential for SkipJob to work with queryable state tracking per CONTEXT.md. No scope creep.

## Issues Encountered
None

## User Setup Required
None - no external service configuration required.

## Next Phase Readiness
- PromotionStore interface ready for WheelManager (Plan 03) to call Promoter.Promote()
- ScheduleStateChecker interface ready for WheelManager dispatch-time re-check
- JobSkipper interface ready for WheelManager to mark skipped jobs
- Promoter.Notify() ready for materializer integration (materializer signals after job creation)

## Self-Check: PASSED

All 7 created/modified files verified present. Both commit hashes (c31432b, 00f54d6) verified in git log.

---
*Phase: 07-two-tier-time-wheel*
*Completed: 2026-02-25*
