---
phase: 06-observability-foundation
plan: 02
subsystem: observability
tags: [structured-logging, context-correlation, slog, prometheus-metrics, ops-server, hot-path-instrumentation]

# Dependency graph
requires:
  - phase: 06-observability-foundation
    plan: 01
    provides: "Prometheus registry, metric definitions, ops server"
  - phase: 05-dispatch-execution
    provides: "Materializer, Dispatcher, RecoveryScanner, PartitionManager to instrument"
provides:
  - "Context-based structured logging with WithLogger, LogFromContext, WithCorrelation helpers"
  - "Hot-path correlation fields: tenant_id, schedule_id, job_id, run_id, component, partition_id"
  - "Metric recording in materializer: DueLag, MisfireTotal, QueueDepth"
  - "Metric recording in dispatcher: JobLatency, RetryTotal, QueueDepth"
  - "Metric recording in partition manager: LeaseChurnTotal with acquired/expired/released actions"
  - "Ops server wired into main.go with configurable port and graceful shutdown"
  - "Configurable log level via cfg.Log.Level in main.go"
  - "OpsConfig section in config with :9090 default and TICK_OPS_ADDR env override"
affects: [07-two-tier-time-wheel, 08-websocket-dispatch, 09-dag-runtime, 10-backpressure, 11-history-api, 12-data-retention]

# Tech tracking
tech-stack:
  added: []
  patterns: [context-logger-enrichment, correlation-propagation-via-context, hot-path-debug-cold-path-info]

key-files:
  created:
    - internal/observability/logging.go
    - internal/observability/logging_test.go
  modified:
    - internal/config/config.go
    - cmd/tick-engine/main.go
    - internal/scheduler/materializer.go
    - internal/dispatch/dispatcher.go
    - internal/dispatch/recovery.go
    - internal/partition/manager.go

key-decisions:
  - "Used slog.Attr slice with explicit []any conversion for WithCorrelation to maintain type safety while supporting slog.Logger.With API"
  - "Hot-path misfire decisions logged at DEBUG level (was INFO) per CONTEXT.md guidance for hot-path operations"
  - "MisfireAction int-to-string conversion uses hardcoded 'skip' label instead of string(int) to avoid Go vet warning about rune conversion"
  - "Ops server shutdown placed after HTTP server but before materializer in shutdown sequence"

patterns-established:
  - "Context enrichment pattern: WithCorrelation(ctx, slog.String('field', value)) at method entry, LogFromContext(ctx) for subsequent logging"
  - "Hot-path operations log at DEBUG; cold-path (lease, recovery, startup) at INFO; errors always logged"
  - "Metrics recorded inline at the point of the event (not deferred) for accuracy"
  - "QueueDepth incremented in materializer on job creation, decremented in dispatcher on completion/dead-letter"

requirements-completed: [OBSV-01, OBSV-02]

# Metrics
duration: 7min
completed: 2026-02-25
---

# Phase 6 Plan 02: Structured Logging with Context Correlation Summary

**Context-based structured logging with correlation fields on all hot-path operations, metrics recording in materializer/dispatcher/partition manager, and ops server wired into main.go lifecycle**

## Performance

- **Duration:** 7 min
- **Started:** 2026-02-25T04:43:53Z
- **Completed:** 2026-02-25T04:50:56Z
- **Tasks:** 2
- **Files modified:** 8

## Accomplishments
- Context-based logging helpers (WithLogger, LogFromContext, WithCorrelation) with 4 comprehensive tests covering default fallback, storage, enrichment, and chained enrichment
- Hot-path materializer emits correlated log lines with tenant_id, schedule_id, component, partition_id and records DueLag, MisfireTotal, QueueDepth metrics
- Hot-path dispatcher emits correlated log lines with tenant_id, schedule_id, job_id, run_id, component, partition_id and records JobLatency, RetryTotal, QueueDepth metrics
- Recovery scanner emits correlated log lines with component and per-job correlation fields (tenant_id, schedule_id, job_id)
- Partition manager records LeaseChurnTotal with "acquired"/"expired"/"released" action labels at all 5 lease lifecycle sites
- main.go creates metrics registry, starts ops server on configurable port, uses configurable log level, shuts down ops server in correct order
- OpsConfig with :9090 default added to config package with TICK_OPS_ADDR env override

## Task Commits

Each task was committed atomically:

1. **Task 1: Create logging helpers and add OpsConfig to config** - `ef85037` (feat)
2. **Task 2: Instrument hot-path components and wire observability in main.go** - `f8ad9a0` (feat)

## Files Created/Modified
- `internal/observability/logging.go` - WithLogger, LogFromContext, WithCorrelation context-based logging helpers
- `internal/observability/logging_test.go` - 4 tests for context propagation and chained correlation
- `internal/config/config.go` - OpsConfig struct with :9090 default, "ops" env prefix in envCallback
- `cmd/tick-engine/main.go` - Configurable log level, metrics registry init, ops server lifecycle
- `internal/scheduler/materializer.go` - WithCorrelation in processSchedule, DueLag/MisfireTotal/QueueDepth recording
- `internal/dispatch/dispatcher.go` - WithCorrelation in executeJob, JobLatency/RetryTotal/QueueDepth recording
- `internal/dispatch/recovery.go` - WithCorrelation in ScanPartitions and per-job context in batch processing
- `internal/partition/manager.go` - LeaseChurnTotal at acquire, expire, release, stale-token, and passive rebalance sites

## Decisions Made
- Used slog.Attr slice with explicit `[]any` conversion for `WithCorrelation` to maintain type safety while supporting `slog.Logger.With` API
- Changed hot-path misfire decisions from INFO to DEBUG level per CONTEXT.md guidance ("Hot-path operations at DEBUG level")
- Used hardcoded "skip" string label for MisfireTotal action instead of `string(MisfireAction)` to avoid Go vet warning about int-to-string rune conversion
- Placed ops server shutdown after HTTP server but before materializer stop in the shutdown sequence

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 1 - Bug] Fixed MisfireAction int-to-string conversion**
- **Found during:** Task 2 (materializer instrumentation)
- **Issue:** Plan specified `string(decision.Action)` for the MisfireTotal action label, but MisfireAction is a Go `int` type, so `string(int)` converts to a Unicode rune (Go vet warning: "conversion from MisfireAction (int) to string yields a string of one rune")
- **Fix:** Used hardcoded "skip" string since we only record MisfireTotal for ActionSkip decisions
- **Files modified:** internal/scheduler/materializer.go
- **Verification:** `go vet` passes cleanly
- **Committed in:** f8ad9a0 (Task 2 commit)

---

**Total deviations:** 1 auto-fixed (1 bug)
**Impact on plan:** Essential fix for correctness. Without it, the metric label would be a Unicode character instead of the intended "skip" string.

## Issues Encountered
- The `cmd/tick-engine/` directory path triggered a gitignore rule for the `tick-engine` binary name; resolved by using `git add -f` for the source file path.

## User Setup Required
None - no external service configuration required.

## Next Phase Readiness
- Phase 6 (Observability Foundation) is complete: metrics registry, ops server, structured logging, correlation, and hot-path instrumentation all in place
- All subsequent v1.1 phases can use observability.WithCorrelation for context propagation and observability metrics for recording
- WebSocketConnections gauge registered but at zero until Phase 8
- Ready to proceed to Phase 7 (Two-Tier Time Wheel)

## Self-Check: PASSED

- All 8 created/modified files exist on disk
- Commit ef85037 (Task 1) verified in git log
- Commit f8ad9a0 (Task 2) verified in git log
- All tests pass: observability (17), scheduler (30), dispatch (21), partition (33), config (24)
- `go build ./cmd/tick-engine/` succeeds
- `go vet ./internal/... ./cmd/...` reports no issues

---
*Phase: 06-observability-foundation*
*Completed: 2026-02-25*
