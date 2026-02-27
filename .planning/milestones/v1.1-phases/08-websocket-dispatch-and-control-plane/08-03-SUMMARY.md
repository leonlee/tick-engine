---
phase: 08-websocket-dispatch-and-control-plane
plan: 03
subsystem: control-plane
tags: [control-plane, rest-api, websocket-dispatch, metrics, main-wiring, shutdown-order]

# Dependency graph
requires:
  - phase: 08-websocket-dispatch-and-control-plane
    plan: 01
    provides: ExecutorHub with DispatchHint, DispatchCommand, DrainExecutor, HandleUpgrade
  - phase: 08-websocket-dispatch-and-control-plane
    plan: 02
    provides: ExecutorClient with reconnect, command dedup, HintHandler
  - phase: 06-observability-foundation
    provides: Metrics registry, AllowedLabels allowlist, OpsServer
  - phase: 07-two-tier-time-wheel
    provides: DispatchQueue, WheelManager, dispatch queue drain pattern
provides:
  - CommandService for validating, tracking, and dispatching pause/resume/drain commands
  - ControlHandler with POST /v1/control/commands and GET /v1/control/commands/{id}
  - CommandHub interface decoupling control package from concrete ExecutorHub
  - Phase 8 metrics: HintsDispatched, HintsAcked, ExecutorReconnections, ControlCommandsIssued, GracePeriodExpirations
  - Full main.go wiring: ExecutorHub, WS listener, dispatch queue hub routing with in-process fallback, control routes
  - wsResultHandler bridging WS executor results to dispatch layer DB persistence
  - Updated shutdown order with WS server and ExecutorHub steps
affects: [09 dag-runtime, 10 backpressure, 11 history-api]

# Tech tracking
tech-stack:
  added: []
  patterns: [command-hub-interface, ws-result-handler-bridge, hub-routing-with-fallback, graceful-shutdown-ws]

key-files:
  created:
    - internal/control/service.go
    - internal/control/service_test.go
    - internal/control/handler.go
    - internal/control/handler_test.go
  modified:
    - internal/observability/metrics.go
    - cmd/tick-engine/main.go
    - config.toml

key-decisions:
  - "CommandHub interface decouples control package from wsconn.ExecutorHub -- depends on interface, not concrete type"
  - "In-memory command status tracking per RESEARCH.md recommendation (no DB for control commands)"
  - "Dispatch queue drain routes through ExecutorHub first, falls back to in-process dispatcher if no WS executors connected"
  - "wsResultHandler bridges WS results to same DB path as in-process dispatcher (CompleteJob/FailJob)"
  - "No auth token configured by default (nil TokenValidator) for development ease; production sets TICK_WEBSOCKET_AUTH_TOKEN"

patterns-established:
  - "Hub routing with fallback: try WS dispatch, fall back to in-process on ErrNoExecutorAvailable"
  - "Result handler bridge: adapt WS ResultMessage to dispatch layer's transactional DB operations"
  - "Shutdown order includes WS server and hub between WheelManager and Dispatcher"

requirements-completed: [CTRL-01, CTRL-02, CTRL-03, WSKT-02]

# Metrics
duration: 3min
completed: 2026-02-25
---

# Phase 8 Plan 3: Control Plane and Main.go Integration Summary

**Operator control plane REST API (pause/resume/drain) with full main.go wiring: ExecutorHub on :8081, dispatch queue routing through hub with in-process fallback, and Phase 8 Prometheus metrics**

## Performance

- **Duration:** 3 min
- **Started:** 2026-02-25T11:00:07Z
- **Completed:** 2026-02-25T11:02:55Z
- **Tasks:** 2
- **Files modified:** 7

## Accomplishments
- CommandService validates, tracks, and dispatches pause/resume/drain commands to executors via CommandHub interface
- HTTP handler exposes POST /v1/control/commands (202 Accepted with command_id) and GET /v1/control/commands/{id} (status polling)
- Phase 8 Prometheus metrics registered: hints dispatched, hints acked, executor reconnections, control commands, grace period expirations
- main.go fully wired with ExecutorHub, WebSocket listener on separate port, dispatch queue hub routing with graceful in-process fallback
- Shutdown order properly sequences WS server and ExecutorHub shutdown between WheelManager and Dispatcher

## Task Commits

Each task was committed atomically:

1. **Task 1: CommandService, HTTP handler for control plane endpoints** - `4f80067` (feat)
2. **Task 2: Phase 8 metrics, main.go integration, config.toml update** - `74e5d9c` (feat)

## Files Created/Modified
- `internal/control/service.go` - CommandService: validate, track, dispatch control commands; CommandHub interface
- `internal/control/service_test.go` - 10 tests: pause, resume, drain, drain-all, validation, status, auto-ID, TTL, idempotency, list-recent
- `internal/control/handler.go` - HTTP handlers for POST/GET control commands, RegisterControlRoutes
- `internal/control/handler_test.go` - 6 tests: create, validation, invalid body, get status, not found, drain via HTTP
- `internal/observability/metrics.go` - Added 5 Phase 8 metrics: HintsDispatched, HintsAcked, ExecutorReconnections, ControlCommandsIssued, GracePeriodExpirations
- `cmd/tick-engine/main.go` - wsResultHandler, ExecutorHub wiring, WS listener, hub routing dispatch queue, control plane routes, shutdown order
- `config.toml` - Added [websocket], [control], [dispatcher], [wheel] sections with commented defaults

## Decisions Made
- CommandHub interface decouples control package from wsconn, following dependency inversion principle
- In-memory command status tracking (map[string]*CommandStatus) per RESEARCH.md -- no DB overhead for control commands
- Dispatch queue drain tries ExecutorHub.DispatchHint first, falls back to in-process Dispatcher on error (backward compatible with Phase 7)
- wsResultHandler uses same transactional DB path as in-process dispatcher (begin tx, CompleteJob/FailJob, commit, decrement QueueDepth)
- No auth token configured by default (nil validator allows all connections) for development; production configures TICK_WEBSOCKET_AUTH_TOKEN

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 1 - Bug] Fixed Job field name ScheduledAt -> ScheduledTime**
- **Found during:** Task 2 (main.go integration)
- **Issue:** Plan referenced `item.Job.ScheduledAt` but the domain.Job struct uses `ScheduledTime` field
- **Fix:** Changed to `item.Job.ScheduledTime.Format(time.RFC3339)`
- **Files modified:** cmd/tick-engine/main.go
- **Verification:** `go build ./cmd/tick-engine/...` succeeds
- **Committed in:** 74e5d9c (Task 2 commit)

---

**Total deviations:** 1 auto-fixed (1 bug)
**Impact on plan:** Trivial field name correction. No scope creep.

## Issues Encountered

None.

## User Setup Required

None - no external service configuration required.

## Next Phase Readiness
- Phase 8 complete: WebSocket infrastructure, executor client, and control plane all wired into main.go
- ExecutorHub is live on configurable port (:8081 default), dispatch queue routes through it with fallback
- Control plane REST API mounted on main chi router at /v1/control/commands
- Ready for Phase 9 (DAG Runtime Resolution) which builds on the dispatch infrastructure

## Self-Check: PASSED

All 7 created/modified files verified on disk. Both task commits (4f80067, 74e5d9c) verified in git log.

---
*Phase: 08-websocket-dispatch-and-control-plane*
*Completed: 2026-02-25*
