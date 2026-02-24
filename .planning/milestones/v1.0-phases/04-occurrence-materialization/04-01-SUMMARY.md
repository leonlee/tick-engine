---
phase: 04-occurrence-materialization
plan: 01
subsystem: scheduler
tags: [dst, timezone, cron, misfire, interval, occurrence, wall-clock]

# Dependency graph
requires:
  - phase: 01-schema-domain
    provides: "Domain types (ScheduleDefinition, ScheduleState, Occurrence, Job) with FSM transitions"
  - phase: 03-schedule-api
    provides: "Schedule definitions stored in DB with timezone, misfire_policy, grace_window_ms fields"
provides:
  - "DST-aware occurrence computation for cron, interval, and one-time schedules"
  - "Misfire policy engine (skip, fire_now, catch_up, next_only, clamp) with grace window"
  - "Wall-clock interval arithmetic with spring-forward gap adjustment"
  - "Composite partial index for materialization loop due-schedule queries"
affects: [04-02, 04-03, 05-executor]

# Tech tracking
tech-stack:
  added: [robfig/cron/v3 (promoted from indirect to direct)]
  patterns: [wall-clock interval arithmetic, DST gap detection via time.Date normalization, zone-boundary overlap detection]

key-files:
  created:
    - internal/scheduler/dst.go
    - internal/scheduler/dst_test.go
    - internal/scheduler/occurrence.go
    - internal/scheduler/occurrence_test.go
    - internal/scheduler/misfire.go
    - internal/scheduler/misfire_test.go
    - internal/storage/migrations/20260223100000_add_materialization_index.sql
  modified:
    - go.mod
    - go.sum

key-decisions:
  - "IsInDSTGap accepts wall-clock components (year/month/day/hour/min/sec) not time.Time, because Go time.Date normalizes gap times making time.Time-based detection impossible"
  - "Wall-clock interval arithmetic via UTC reference: extract components, add duration in UTC, reconstruct in target location to avoid DST interference"
  - "Cron DST gap recovery: detect days skipped by robfig/cron Schedule.Next(), infer target hour/minute from adjacent days, generate gap-adjusted occurrence at zone transition end"

patterns-established:
  - "DST gap detection: compare time.Date output hour/minute with intended components; mismatch = gap"
  - "Fall-back overlap detection: IsDST=false + ZoneBounds start within 1 hour = second pass"
  - "Misfire policy engine: pure function returning MisfireDecision, caller handles logging and persistence"

requirements-completed: [SCHED-04, SCHED-06]

# Metrics
duration: 10min
completed: 2026-02-23
---

# Phase 04 Plan 01: Occurrence Computation Foundation Summary

**DST-aware occurrence computation for cron/interval/one-time schedules with 5-policy misfire engine and materialization query index**

## Performance

- **Duration:** 10 min
- **Started:** 2026-02-23T14:16:37Z
- **Completed:** 2026-02-23T14:27:12Z
- **Tasks:** 3
- **Files modified:** 9

## Accomplishments
- Pure-function DST handling: spring-forward gap detection with zone boundary adjustment, fall-back overlap detection to ensure single-fire semantics
- Timezone-aware occurrence computation covering all 3 schedule types (cron with gap-skipped day recovery, interval with wall-clock arithmetic, one-time with already-fired guard)
- Complete misfire policy engine implementing all 5 policies (skip, fire_now, catch_up, next_only, clamp) with configurable grace window
- Composite partial index on schedule_states(partition_id, next_fire_time) WHERE state='active' AND deleted_at IS NULL for efficient materialization queries
- 25 tests covering DST transitions, all schedule types, all misfire policies, edge cases (empty window, max catchup, ends_at)

## Task Commits

Each task was committed atomically:

1. **Task 1: Add composite partial index for materialization queries** - `af99e24` (chore)
2. **Task 2: RED -- Write failing tests for DST, occurrence, misfire** - `8604718` (test)
3. **Task 3: GREEN -- Implement DST handling, occurrence computation, misfire policies** - `eafc80b` (feat)

## Files Created/Modified
- `internal/scheduler/dst.go` - DST gap/overlap detection, wall-clock interval computation
- `internal/scheduler/dst_test.go` - 7 tests covering spring-forward, fall-back, normal, interval across DST
- `internal/scheduler/occurrence.go` - Timezone-aware occurrence computation for cron, interval, one-time
- `internal/scheduler/occurrence_test.go` - 10 tests covering all schedule types, DST, ends_at, catchup window
- `internal/scheduler/misfire.go` - Misfire policy engine with ActionFire/ActionSkip decisions
- `internal/scheduler/misfire_test.go` - 8 tests covering all 5 policies, on-time, default, custom grace
- `internal/storage/migrations/20260223100000_add_materialization_index.sql` - Composite partial index for due-schedule queries
- `go.mod` - robfig/cron/v3 promoted from indirect to direct dependency
- `go.sum` - Updated checksums

## Decisions Made
- **IsInDSTGap API uses wall-clock components, not time.Time:** Go's `time.Date` normalizes gap times non-deterministically (Go issue #24551), making it impossible to detect a gap from a `time.Time` value alone. The function accepts year/month/day/hour/minute/second as separate parameters and compares the requested values against what `time.Date` produces.
- **Wall-clock interval arithmetic via UTC reference:** To avoid DST interference when adding duration to wall-clock components, we extract the base time's components, construct a UTC reference, add the duration there, then reconstruct in the target timezone. This ensures "every 30 minutes" means 30 wall-clock minutes.
- **Cron gap recovery via adjacent-day inference:** robfig/cron v3 silently skips gap times (documented behavior). We detect skipped days by checking if `Next()` jumped further than expected, infer the target hour/minute from what the schedule produces on adjacent days, and generate a gap-adjusted occurrence at the zone transition end.

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 1 - Bug] Changed IsInDSTGap signature from time.Time to wall-clock components**
- **Found during:** Task 2/3 (test writing and implementation)
- **Issue:** Plan specified `IsInDSTGap(t time.Time, loc *time.Location)` but Go's `time.Date` normalizes gap times, so a `time.Time` can never represent a gap time. Tests were impossible to write correctly with the original signature.
- **Fix:** Changed to `IsInDSTGap(year int, month time.Month, day, hour, min, sec int, loc *time.Location)` accepting intended wall-clock components. Added `AdjustForDSTGap` as convenience wrapper.
- **Files modified:** `internal/scheduler/dst.go`, `internal/scheduler/dst_test.go`
- **Verification:** TestIsInDSTGap_SpringForward passes, detecting 2:30 AM gap on March 8, 2026
- **Committed in:** eafc80b (Task 3 commit)

**2. [Rule 1 - Bug] Fixed CatchUp test data: occurrences too close to now**
- **Found during:** Task 3 (implementation)
- **Issue:** Test created 5 occurrences at 10:00-10:04 with now=10:05, but the last occurrence (10:04) was only 60s old -- exactly at the grace window boundary, causing it to be classified as "on_time" instead of missed.
- **Fix:** Changed `now` to 10:10 so all 5 occurrences are clearly outside the 60s grace window.
- **Files modified:** `internal/scheduler/misfire_test.go`
- **Verification:** TestApplyMisfirePolicy_CatchUp passes with all 5 occurrences correctly identified as catch_up
- **Committed in:** eafc80b (Task 3 commit)

**3. [Rule 1 - Bug] Fixed Cron SpringForward test window: now too early to include 2 occurrences**
- **Found during:** Task 3 (implementation)
- **Issue:** Test expected 2 cron occurrences (Mar 8 gap-adjusted + Mar 9 normal) but set now=Mar 9 00:00, which is before the Mar 9 2:30 AM occurrence.
- **Fix:** Extended now to Mar 10 00:00 to include both the gap-adjusted Mar 8 and normal Mar 9 occurrences.
- **Files modified:** `internal/scheduler/occurrence_test.go`
- **Verification:** TestComputeOccurrences_Cron_SpringForward passes with 2 correct occurrences
- **Committed in:** eafc80b (Task 3 commit)

---

**Total deviations:** 3 auto-fixed (3 bugs -- 1 API design issue from Go stdlib limitation, 2 test data issues)
**Impact on plan:** All fixes necessary for correctness. The API signature change is the most significant: it reflects a real constraint of Go's time package. No scope creep.

## Issues Encountered
- robfig/cron v3 silently skips DST gap times as documented in their README. Required implementing a gap recovery mechanism that walks skipped days and infers the cron's target hour/minute from adjacent days.
- Go's `time.Date` behavior for DST gap times is non-deterministic per Go issue #24551 (won't fix, Go 1 compatibility). This is a well-known pitfall anticipated in the research phase.

## User Setup Required

None - no external service configuration required.

## Next Phase Readiness
- Pure algorithmic building blocks (DST, occurrence computation, misfire policy) ready for composition in Plan 02 (OccurrenceRepository, JobRepository) and Plan 03 (Materializer loop)
- Exported functions: `IsInDSTGap`, `AdjustForDSTGap`, `IsInFallBackOverlap`, `NextIntervalOccurrence`, `ComputeOccurrences`, `ApplyMisfirePolicy`
- Exported types: `OccurrenceResult`, `MisfireDecision`, `MisfireAction`, `ActionFire`, `ActionSkip`

---
*Phase: 04-occurrence-materialization*
*Completed: 2026-02-23*
