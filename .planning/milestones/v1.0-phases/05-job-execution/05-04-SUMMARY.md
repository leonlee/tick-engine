---
phase: 05-job-execution
plan: 04
subsystem: dispatch
tags: [dead-letter, replay, dispatcher, materializer, lifecycle, config, recovery, go, chi]

# Dependency graph
requires:
  - phase: 01-schema-domain
    provides: "Job, Run, DeadLetter domain models; FSMs; dead_letters table with replay_of, expires_at"
  - phase: 04-occurrence-materialization
    provides: "Materializer creates jobs in queued state; TxBeginner pattern"
  - phase: 05-job-execution
    plan: 01
    provides: "Handler interface, RetryPolicy, SQL migration for heartbeat/handler_ref columns"
  - phase: 05-job-execution
    plan: 02
    provides: "JobRepository with execution methods, RunRepository, DeadLetterRepository with ReplayInTx"
  - phase: 05-job-execution
    plan: 03
    provides: "Dispatcher with handler registry, heartbeat, retry, dead-letter, RecoveryScanner"
provides:
  - "DeadLetterService with query (list, get), single replay, and bulk replay"
  - "DeadLetterHandler with 4 HTTP endpoints for dead-letter management"
  - "Materializer-to-Dispatcher handoff via JobDispatcher interface (nil-safe)"
  - "DispatcherConfig section in config.go with TICK_DISPATCHER_ env overrides"
  - "Full main.go lifecycle: Config -> Pools -> Migrations -> Bootstrap -> Lease -> Dispatcher -> Recovery -> API -> Materializer -> HTTP"
  - "Correct shutdown ordering: HTTP -> Materializer -> Dispatcher -> Recovery -> Lease -> Raft -> Pools"
  - "Dead-letter API routes registered under /v1 with tenant middleware"
affects: [07-websocket-executors]

# Tech tracking
tech-stack:
  added: []
  patterns: ["dispatcherAdapter bridges Materializer.JobDispatcher to dispatch.Dispatcher", "RegisterDeadLetterRoutes for late binding routes in main.go", "Post-commit dispatch: Materializer dispatches AFTER tx.Commit, never inside transaction"]

key-files:
  created:
    - "internal/service/dead_letter.go"
    - "internal/api/handler/dead_letter.go"
  modified:
    - "internal/scheduler/materializer.go"
    - "internal/scheduler/materializer_test.go"
    - "internal/config/config.go"
    - "cmd/tick-engine/main.go"
    - "internal/api/server.go"

key-decisions:
  - "JobDispatcher interface passes handlerRef and retryConfig from ScheduleDefinition so Dispatcher avoids schedule lookup"
  - "Dispatcher created before Materializer in main.go; Materializer stopped before Dispatcher in shutdown"
  - "dispatcherAdapter in main.go bridges scheduler.JobDispatcher to dispatch.Dispatcher (not shared interface)"
  - "RegisterDeadLetterRoutes function enables late-binding dead-letter routes without coupling API Dependencies to dispatch"
  - "BulkReplay uses per-entry transactions (not single bulk tx) for partial progress on failures"
  - "Recovery scanner runs as goroutine with context cancellation for clean shutdown"

patterns-established:
  - "Post-commit dispatch: collect jobs during transaction, dispatch after commit"
  - "Late-binding API routes: RegisterXRoutes for routes wired outside NewDependencies"
  - "Adapter pattern in main.go for cross-package interface bridging"

requirements-completed: [EXEC-02, EXEC-07, FAIL-03]

# Metrics
duration: 7min
completed: 2026-02-24
---

# Phase 5 Plan 4: End-to-End Wiring Summary

**Dead-letter API with query/replay endpoints, Materializer-to-Dispatcher handoff after commit, DispatcherConfig with env overrides, and full main.go lifecycle with correct shutdown ordering**

## Performance

- **Duration:** 7 min
- **Started:** 2026-02-24T03:19:43Z
- **Completed:** 2026-02-24T03:27:22Z
- **Tasks:** 2
- **Files modified:** 7

## Accomplishments
- DeadLetterService with GetByID, List, Replay (fresh idempotency key), and BulkReplay with tenant isolation
- DeadLetterHandler exposing 4 HTTP endpoints: GET /v1/dead-letters, GET /v1/dead-letters/{id}, POST /v1/dead-letters/{id}/replay, POST /v1/dead-letters/replay
- Materializer hands off created jobs to Dispatcher AFTER transaction commit via nil-safe JobDispatcher interface
- DispatcherConfig with 7 settings (heartbeat, timeout, concurrency, recovery, retention) loaded from config.toml with TICK_DISPATCHER_ env overrides
- main.go wires full execution pipeline: Dispatcher, RecoveryScanner, dead-letter API, Materializer with dispatcher
- Correct shutdown order: HTTP -> Materializer -> Dispatcher -> Recovery Scanner -> Lease Manager -> Raft -> Pools
- All 17 dispatch tests and 10 materializer tests continue passing (backward compatible)

## Task Commits

Each task was committed atomically:

1. **Task 1: Dead-letter service and HTTP handlers** - `328d336` (feat)
2. **Task 2: Materializer-Dispatcher handoff, config, main.go lifecycle** - `fe452d6` (feat)

## Files Created/Modified
- `internal/service/dead_letter.go` - DeadLetterService with query, single replay, and bulk replay business logic
- `internal/api/handler/dead_letter.go` - HTTP handlers for dead-letter list, get, replay, and bulk replay
- `internal/scheduler/materializer.go` - Added JobDispatcher interface, dispatcher field, post-commit dispatch of created jobs
- `internal/scheduler/materializer_test.go` - Updated all 10 NewMaterializer calls with nil dispatcher for backward compatibility
- `internal/config/config.go` - Added DispatcherConfig struct, defaults, validation, env callback prefix
- `cmd/tick-engine/main.go` - Full lifecycle: Dispatcher creation, RecoveryScanner goroutine, dead-letter API registration, dispatcherAdapter, shutdown ordering
- `internal/api/server.go` - Added RegisterDeadLetterRoutes for late-binding dead-letter endpoints with tenant middleware

## Decisions Made
- JobDispatcher interface passes handlerRef and retryConfig from ScheduleDefinition so the Dispatcher doesn't need to look up the schedule definition
- Dispatcher is created before Materializer in startup but stopped after Materializer in shutdown (Materializer feeds Dispatcher, so Materializer stops first to prevent new dispatches, then Dispatcher drains)
- dispatcherAdapter in main.go bridges scheduler.JobDispatcher interface to dispatch.Dispatcher -- keeps the two packages decoupled without a shared interface
- RegisterDeadLetterRoutes is a standalone function rather than extending Dependencies, because dead-letter handlers depend on the dispatch layer which is wired in main.go (not in api.NewDependencies)
- BulkReplay processes each dead-letter entry in its own transaction for partial progress on failures rather than all-or-nothing
- Recovery scanner runs as a goroutine with context cancellation for clean shutdown ordering

## Deviations from Plan

None - plan executed exactly as written.

## Issues Encountered

None.

## User Setup Required

None - no external service configuration required.

## Next Phase Readiness
- Phase 5 is fully complete: all 4 plans executed successfully
- Complete execution pipeline from materializer through Dispatcher to handlers is wired
- Dead-letter management API enables inspection and replay of failed jobs
- Handler registration is ready for application code (`dispatcher.Register("my-handler", myHandler)`)
- Phase 6 (time wheel optimization) can proceed building on this execution foundation
- Phase 7 (WebSocket executors) can extend the Dispatcher with remote executor support

## Self-Check: PASSED

- All 7 files verified on disk
- All 2 commits (328d336, fe452d6) verified in git log

---
*Phase: 05-job-execution*
*Completed: 2026-02-24*
