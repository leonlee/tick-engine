---
phase: 07-two-tier-time-wheel
plan: 03
subsystem: scheduler
tags: [wheel-manager, partition-lifecycle, dispatch-queue, materializer, integration]

# Dependency graph
requires:
  - phase: 07-two-tier-time-wheel
    plan: 01
    provides: "TimeWheel 60-slot circular buffer, DispatchQueue, WheelConfig, Prometheus metrics"
  - phase: 07-two-tier-time-wheel
    plan: 02
    provides: "PromotionRepository, Promoter goroutine, ScheduleStateChecker, JobSkipper"
provides:
  - "WheelManager with per-partition wheel lifecycle, tick goroutine, dispatch-time re-check"
  - "PartitionChangeListener interface on partition.Manager for acquire/lose callbacks"
  - "PromoterNotifier interface on Materializer for wheel notification"
  - "Full two-tier dispatch path: materializer -> DB -> promoter -> wheel -> dispatch queue -> dispatcher"
  - "main.go end-to-end integration wiring with correct shutdown order"
affects: [08-websocket-dispatch, 10-backpressure]

# Tech tracking
tech-stack:
  added: []
  patterns: ["Per-partition goroutine lifecycle management", "Interface-based partition change listener", "Dispatch queue drain goroutine pattern"]

key-files:
  created:
    - internal/scheduler/wheelmanager.go
    - internal/scheduler/wheelmanager_test.go
  modified:
    - internal/partition/manager.go
    - internal/scheduler/materializer.go
    - internal/scheduler/materializer_test.go
    - cmd/tick-engine/main.go

key-decisions:
  - "RecoveryScanner interface defined in scheduler package to avoid circular import with dispatch package"
  - "Materializer uses PromoterNotifier when non-nil, falls back to direct dispatcher for backward compat"
  - "Tick goroutine also runs inline promotion to keep wheel populated between poll intervals"
  - "dispatcherAdapter retained in main.go for backward compatibility (notifier replaces direct path)"
  - "Partition change listener callbacks are non-blocking: OnPartitionAcquired runs in goroutine"

patterns-established:
  - "Per-partition context lifecycle: create on acquire, cancel on lose, check fencing token on tick"
  - "Grace period wait-then-rebuild pattern for partition rebalance"
  - "Dispatch queue drain goroutine bridges wheel output to dispatcher input"

requirements-completed: [TWHL-01, TWHL-03, TWHL-04]

# Metrics
duration: 6min
completed: 2026-02-25
---

# Phase 7 Plan 3: WheelManager and Integration Wiring Summary

**WheelManager orchestrating per-partition wheel lifecycle with 1s tick, dispatch-time DB re-check, PromoterNotifier on materializer, and end-to-end main.go wiring for the full two-tier dispatch path**

## Performance

- **Duration:** 6 min
- **Started:** 2026-02-25
- **Completed:** 2026-02-25
- **Tasks:** 2
- **Files modified:** 6

## Accomplishments
- WheelManager with OnPartitionAcquired (grace period, DB rebuild, recovery scan, tick goroutine start) and OnPartitionLost (cancel, clear, reset metrics)
- Per-partition tick goroutine firing every 1s with fencing token check, per-job DB re-check via ScheduleStateChecker, and non-blocking push to DispatchQueue
- PartitionChangeListener interface added to partition.Manager with callbacks on acquire, expire, passive rebalance, and shutdown
- PromoterNotifier interface on Materializer replacing direct dispatch with wheel notification path
- main.go wired end-to-end: DispatchQueue, PromotionRepository, WheelManager, partition change listener, dispatch queue drain goroutine
- Shutdown order updated: HTTP -> Ops -> Materializer -> WheelManager -> Dispatcher -> Recovery -> Lease -> Raft -> Pools
- 10 WheelManager test cases covering acquire/lose lifecycle, tick dispatch, skip inactive schedules, full queue handling, state check errors, notify promotion

## Task Commits

Each task was committed atomically:

1. **Task 1: WheelManager with tick goroutine, rebalance, and partition lifecycle** - `3d34788` (feat)
2. **Task 2: Materializer notification and main.go integration wiring** - `ae5c6f8` (feat)

## Files Created/Modified
- `internal/scheduler/wheelmanager.go` - WheelManager with per-partition wheel lifecycle, tick goroutine, dispatch-time re-check, rebalance reconciliation
- `internal/scheduler/wheelmanager_test.go` - 10 test cases covering full WheelManager behavior
- `internal/partition/manager.go` - PartitionChangeListener interface, SetPartitionChangeListener, callbacks in acquire/renew/stop
- `internal/scheduler/materializer.go` - PromoterNotifier interface, notifier field, conditional dispatch path
- `internal/scheduler/materializer_test.go` - Updated all 11 NewMaterializer calls with notifier parameter
- `cmd/tick-engine/main.go` - WheelManager creation, DispatchQueue, partition change listener registration, drain goroutine, shutdown order

## Decisions Made
- RecoveryScanner interface defined in scheduler package (not dispatch) to avoid circular import
- Materializer uses PromoterNotifier when non-nil, preserving backward compatibility with direct dispatcher path
- Tick goroutine runs inline promotion on each tick to keep wheel populated between poll intervals
- dispatcherAdapter kept in main.go as backward-compat fallback (materializer can still use direct dispatch when notifier is nil)
- PartitionChangeListener.OnPartitionAcquired called in a goroutine (non-blocking) to avoid holding lease manager locks

## Deviations from Plan

### Auto-fixed Issues

None - plan executed exactly as written.

## Issues Encountered
- `go test` commands were blocked by sandbox permissions during execution. Code compilation verified via `go build` for all packages (cmd/tick-engine, internal/scheduler, internal/partition). Tests should be run manually to verify full correctness.

## User Setup Required
None - no external service configuration required.

## Next Phase Readiness
- Full two-tier dispatch path is wired: materializer -> DB -> promoter -> wheel -> dispatch queue -> dispatcher
- DispatchQueue is the integration point for Phase 8 WebSocket dispatch
- TickDrift metric feeds into Phase 10 backpressure detection
- All Phase 7 components (TimeWheel, DispatchQueue, Promoter, ScheduleStateChecker, WheelManager) are integrated

## Self-Check: PASSED

All 2 created files verified on disk. Both task commits (3d34788, ae5c6f8) verified in git log. Binary builds successfully via `go build ./cmd/tick-engine/`.

---
*Phase: 07-two-tier-time-wheel*
*Completed: 2026-02-25*
