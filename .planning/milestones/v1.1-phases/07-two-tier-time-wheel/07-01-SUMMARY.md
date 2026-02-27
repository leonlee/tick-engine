---
phase: 07-two-tier-time-wheel
plan: 01
subsystem: scheduler
tags: [time-wheel, dispatch-queue, circular-buffer, prometheus, config]

# Dependency graph
requires:
  - phase: 06-observability-foundation
    provides: Prometheus registry with label allowlist, WithCorrelation logging pattern
provides:
  - TimeWheel 60-slot circular buffer with Add, Tick, Clear, Size, Rebuild and job ID dedup
  - DispatchQueue with non-blocking Push backed by buffered Go channel
  - WheelConfig section with PromotionWindow, DispatchQueueDepth, RebalanceGracePeriod, PromotionPollInterval
  - 4 Prometheus metrics for wheel observability (te_tick_drift_seconds, te_wheel_size, te_promotion_latency_seconds, te_dispatch_recheck_skipped_total)
  - JobStateSkipped terminal state with queued->skipped transition (test coverage added; constant already committed by prior agent in 07-02)
affects: [07-02-promoter, 07-03-wheel-manager, 08-websocket-dispatch]

# Tech tracking
tech-stack:
  added: []
  patterns: [60-slot circular buffer with mutex, non-blocking channel push, FIFO ordering by CreatedAt]

key-files:
  created:
    - internal/scheduler/wheel.go
    - internal/scheduler/wheel_test.go
    - internal/scheduler/dispatchqueue.go
    - internal/scheduler/dispatchqueue_test.go
    - internal/storage/migrations/20260225100001_add_job_skipped_state.sql
  modified:
    - internal/config/config.go
    - internal/config/config_test.go
    - internal/observability/metrics.go
    - internal/observability/metrics_test.go
    - internal/domain/job_test.go

key-decisions:
  - "WheelConfig defaults: PromotionWindow=2m, DispatchQueueDepth=5000, RebalanceGracePeriod=45s, PromotionPollInterval=10s"
  - "Slot sorting by Job.CreatedAt ensures FIFO ordering within same-second slot per CONTEXT.md locked decision"
  - "Job ID dedup set (promoted map) prevents double-promotion per RESEARCH.md Pitfall 5"

patterns-established:
  - "TimeWheel: 60-slot circular buffer with mutex, Add places by ScheduledAt.Second(), Tick drains current slot and advances"
  - "DispatchQueue: buffered channel wrapper with non-blocking Push returning bool"

requirements-completed: [TWHL-01, TWHL-02]

# Metrics
duration: 5min
completed: 2026-02-25
---

# Phase 7 Plan 1: Foundation Data Structures Summary

**60-slot circular buffer TimeWheel with job ID dedup, buffered-channel DispatchQueue, WheelConfig with 4 tunable fields, and 4 wheel-specific Prometheus metrics**

## Performance

- **Duration:** 5 min
- **Started:** 2026-02-25T07:22:25Z
- **Completed:** 2026-02-25T07:27:54Z
- **Tasks:** 2
- **Files modified:** 10

## Accomplishments
- TimeWheel with Add/Tick/Clear/Size/Rebuild, FIFO slot ordering by CreatedAt, and job ID dedup via promoted set
- DispatchQueue with non-blocking Push, channel-backed FIFO drain, and Len/Close lifecycle
- WheelConfig integrated into config.go with defaults, TICK_WHEEL_* env override, and validation
- 4 new Prometheus metrics (TickDrift, WheelSize, PromotionLatency, DispatchRecheckSkipped) registered with allowlist compliance
- Test coverage for queued->skipped transition and skipped as terminal state added to job_test.go

## Task Commits

Each task was committed atomically:

1. **Task 1: TimeWheel data structure and DispatchQueue with tests** - `f510474` (feat)
2. **Task 2: WheelConfig, Prometheus metrics, and job skipped state** - `a15e23b` (feat)

## Files Created/Modified
- `internal/scheduler/wheel.go` - TimeWheel 60-slot circular buffer with Add, Tick, Clear, Size, Rebuild
- `internal/scheduler/wheel_test.go` - 9 table-driven test cases covering slot placement, dedup, wraparound, FIFO, clear, size, rebuild
- `internal/scheduler/dispatchqueue.go` - DispatchQueue wrapping buffered Go channel with non-blocking Push
- `internal/scheduler/dispatchqueue_test.go` - 5 test cases covering capacity, full queue, FIFO, len, close
- `internal/config/config.go` - Added WheelConfig struct, defaults, env callback prefix, validation
- `internal/config/config_test.go` - Tests for WheelConfig defaults, env overrides, envCallback mapping
- `internal/observability/metrics.go` - 4 new metric variables (TickDrift, WheelSize, PromotionLatency, DispatchRecheckSkipped) and registration
- `internal/observability/metrics_test.go` - Updated allowlist test to cover all 11 metrics
- `internal/domain/job_test.go` - Added queued->skipped valid transition and skipped as terminal state test coverage
- `internal/storage/migrations/20260225100001_add_job_skipped_state.sql` - Documentation migration for skipped job state

## Decisions Made
- WheelConfig defaults chosen per RESEARCH.md recommendations: 2m promotion window, 5000 queue depth, 45s grace period, 10s poll interval
- Slot FIFO ordering uses Job.CreatedAt (not ScheduledAt) per CONTEXT.md locked decision on dispatch ordering
- Job ID dedup uses promoted map cleared on Clear/Rebuild per RESEARCH.md Pitfall 5
- DB migration is a documentation marker since jobs.state uses TEXT with app-level FSM (no CHECK constraint to update)

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 3 - Blocking] JobStateSkipped already committed by prior 07-02 agent**
- **Found during:** Task 2 (job skipped state)
- **Issue:** A prior agent commit (c31432b) already added JobStateSkipped constant and queued->skipped transition to domain/job.go as part of 07-02 plan execution
- **Fix:** Focused on adding test coverage for the existing changes rather than duplicating the domain changes. Added queued->skipped to valid transitions test and skipped to terminal states test.
- **Files modified:** internal/domain/job_test.go
- **Verification:** All domain tests pass, including new skipped state coverage

---

**Total deviations:** 1 auto-fixed (1 blocking -- prior work already committed)
**Impact on plan:** Minimal -- the domain changes were already correct, only needed test coverage additions.

## Issues Encountered
None

## User Setup Required
None - no external service configuration required.

## Next Phase Readiness
- TimeWheel and DispatchQueue are ready for Plan 02 (Promoter) to use for DB-to-wheel pipeline
- WheelConfig provides all configuration fields needed by Plan 02 and Plan 03
- Prometheus metrics ready for Plan 03 (WheelManager) to instrument tick drift and wheel size
- All existing tests continue to pass (`go vet ./...` clean)

## Self-Check: PASSED

All 6 created files verified on disk. Both task commits (f510474, a15e23b) verified in git log.

---
*Phase: 07-two-tier-time-wheel*
*Completed: 2026-02-25*
