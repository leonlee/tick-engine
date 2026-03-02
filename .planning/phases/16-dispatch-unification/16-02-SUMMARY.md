---
phase: 16-dispatch-unification
plan: 02
subsystem: dispatch
tags: [go-interface, dependency-injection, caller-migration, dead-code-removal]

# Dependency graph
requires:
  - phase: 16-dispatch-unification
    plan: 01
    provides: "JobDispatcher interface, WSDispatcher adapter, SetDepthTracker setter"
provides:
  - "All dispatch callers migrated to unified JobDispatcher interface"
  - "RecoveryScanner decoupled from concrete *Dispatcher via interface + TxBeginner injection"
  - "Materializer legacy direct dispatch path removed (dead code since Phase 7)"
  - "main.go drain goroutine uses WSDispatcher + in-process Dispatcher through unified interface"
  - "QueueDepthTracker wired into Dispatcher in main.go"
affects: []

# Tech tracking
tech-stack:
  added: []
  patterns: ["TxBeginner extraction from concrete type for interface-based dependency injection"]

key-files:
  created: []
  modified:
    - "internal/dispatch/recovery.go"
    - "internal/dispatch/recovery_test.go"
    - "internal/dispatch/dispatcher_test.go"
    - "internal/scheduler/materializer.go"
    - "internal/scheduler/materializer_test.go"
    - "cmd/tick-engine/main.go"

key-decisions:
  - "TxBeginner extracted as separate RecoveryScanner parameter to keep JobDispatcher interface narrow (Dispatch-only)"
  - "Materializer dispatcher field removed entirely rather than migrated to dispatch.JobDispatcher (notifier path is the only active code path since Phase 7)"
  - "Drain goroutine uses WSDispatcher and Dispatcher concretely for transport selection, while other callers use the abstract interface"

patterns-established:
  - "Interface extraction with separate infrastructure injection: RecoveryScanner takes JobDispatcher + TxBeginner instead of concrete *Dispatcher"

requirements-completed: [DISP-01, DISP-02]

# Metrics
duration: 5min
completed: 2026-03-02
---

# Phase 16 Plan 02: Caller Migration Summary

**All dispatch callers migrated to unified JobDispatcher interface with dead code removal and QueueDepthTracker wiring in main.go**

## Performance

- **Duration:** 5 min
- **Started:** 2026-03-02T05:02:35Z
- **Completed:** 2026-03-02T05:08:33Z
- **Tasks:** 2
- **Files modified:** 6

## Accomplishments
- Migrated RecoveryScanner from concrete *Dispatcher to JobDispatcher interface with separate TxBeginner injection
- Removed Materializer's legacy direct dispatch path and local JobDispatcher interface (dead code since Phase 7)
- Removed dispatcherAdapter from main.go and wired QueueDepthTracker into Dispatcher
- Refactored drain goroutine to use WSDispatcher for WebSocket path with in-process Dispatcher fallback
- Full project builds, vets, and all tests pass (including full test suite)

## Task Commits

Each task was committed atomically:

1. **Task 1: Migrate RecoveryScanner and remove Materializer legacy dispatch** - `4c6e3b2` (feat)
2. **Task 2: Wire unified dispatch in main.go and verify end-to-end** - `bc24f4b` (feat)

## Files Created/Modified
- `internal/dispatch/recovery.go` - RecoveryScanner accepts JobDispatcher + TxBeginner, failStaleJob uses injected txPool, dispatch error handling
- `internal/dispatch/recovery_test.go` - Updated NewRecoveryScanner calls with txPool parameter
- `internal/dispatch/dispatcher_test.go` - Updated NewRecoveryScanner calls in integration tests
- `internal/scheduler/materializer.go` - Removed dispatcher field, local JobDispatcher interface, legacy dispatch else-if block, unused json import
- `internal/scheduler/materializer_test.go` - Removed dispatcher parameter from all NewMaterializer calls
- `cmd/tick-engine/main.go` - Removed dispatcherAdapter, wired SetDepthTracker, updated RecoveryScanner/Materializer construction, refactored drain goroutine with WSDispatcher

## Decisions Made
- TxBeginner extracted as separate RecoveryScanner parameter to keep JobDispatcher interface narrow (single Dispatch method)
- Materializer dispatcher field removed entirely rather than migrated -- the notifier path is the only active code path since Phase 7, so migrating to the new interface would be unused code
- Drain goroutine uses WSDispatcher and Dispatcher concretely because it IS the transport selection logic; other callers use the abstract interface

## Deviations from Plan

None - plan executed exactly as written.

## Issues Encountered
None

## User Setup Required
None - no external service configuration required.

## Next Phase Readiness
- Phase 16 (Dispatch Unification) complete -- all callers use unified JobDispatcher interface
- Transport selection is now a wiring concern in main.go only
- QueueDepthTracker fully wired end-to-end (materializer Inc, dispatcher Dec via tracker)

## Self-Check: PASSED

All 6 modified files exist. Both commits verified (4c6e3b2, bc24f4b). RecoveryScanner uses JobDispatcher interface. No JobDispatcher in materializer.go. No dispatcherAdapter in main.go. WSDispatcher used in drain goroutine.

---
*Phase: 16-dispatch-unification*
*Completed: 2026-03-02*
