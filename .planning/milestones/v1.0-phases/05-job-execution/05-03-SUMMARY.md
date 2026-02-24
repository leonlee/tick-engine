---
phase: 05-job-execution
plan: 03
subsystem: dispatch
tags: [dispatcher, handler-registry, heartbeat, timeout, retry, dead-letter, concurrency, recovery, panic-recovery, goroutine]

# Dependency graph
requires:
  - phase: 01-schema-domain
    provides: "Job, Run, DeadLetter domain models; FSMs with valid state transitions"
  - phase: 04-occurrence-materialization
    provides: "Materializer creates jobs in queued state; TxBeginner pattern for testability"
  - phase: 05-job-execution
    plan: 01
    provides: "Handler interface, HandleFunc adapter, Result type, JobContext with ExtendTimeout, RetryPolicy/ShouldRetry/ComputeRetryDelay"
  - phase: 05-job-execution
    plan: 02
    provides: "JobRepository (claim, complete, fail, retry, timeout, dead-letter, heartbeat, concurrency, stale-scan), RunRepository, DeadLetterRepository"
provides:
  - "Dispatcher with handler registry, non-blocking Dispatch, goroutine-per-job execution"
  - "Automatic heartbeat goroutine per job with periodic DB updates"
  - "Timeout enforcement via context.WithTimeout and context cancellation"
  - "Retry engine integration: evaluates policy on failure, schedules retry with computed delay"
  - "Dead-letter processing with full execution history metadata (all run attempts)"
  - "Per-executor capacity limiting via semaphore (MaxConcurrentPerExecutor)"
  - "Per-tenant concurrency control via DB count check at dispatch time"
  - "Panic recovery: catches handler panics, converts to retryable failures"
  - "RecoveryScanner: fails stale running jobs, re-dispatches queued jobs on partition acquisition"
  - "Graceful shutdown: cancels active contexts, waits for in-flight goroutines"
affects: [05-job-execution, 07-websocket-executors]

# Tech tracking
tech-stack:
  added: []
  patterns: ["Interface-based dependency injection (JobStore/RunStore/DeadLetterStore/TxBeginner) for testability", "sync.Map for activeJobs tracking", "Buffered channel as semaphore for goroutine limiting", "DispatchRequest wrapper to pass retry config without schema changes", "Batch processing with pauses to prevent retry storm on recovery"]

key-files:
  created:
    - "internal/dispatch/dispatcher.go"
    - "internal/dispatch/recovery.go"
    - "internal/dispatch/dispatcher_test.go"
  modified: []

key-decisions:
  - "DispatchRequest wraps job with RetryConfig and HandlerRef to avoid schema changes to jobs table"
  - "Heartbeat goroutine per-job sends periodic UpdateHeartbeat; ExtendTimeout logged for observability in Phase 5"
  - "processResult re-queries ListByJobID for accurate attempt count rather than trusting in-memory state"
  - "failJobNoHandler immediately dead-letters with no run record (no handler means no execution attempt)"
  - "Recovery scanner uses batch processing with configurable pause to prevent retry storm (RESEARCH.md Pitfall 2)"
  - "RunPeriodic adds 0-10s startup jitter to prevent thundering herd after cluster restart"

patterns-established:
  - "DispatchRequest: wraps domain.Job with execution context (retry config, handler ref, concurrency limit)"
  - "Mock function-field pattern for test doubles (mockJobStore, mockRunStore, mockDeadLetterStore)"
  - "waitForCondition helper for async test assertions with polling"

requirements-completed: [EXEC-01, EXEC-02, EXEC-04, FAIL-01, FAIL-03]

# Metrics
duration: 6min
completed: 2026-02-24
---

# Phase 5 Plan 3: Dispatcher and Recovery Scanner Summary

**Core Dispatcher with goroutine-per-job execution, automatic heartbeats, retry/dead-letter engine, concurrency control, panic recovery, and partition recovery scanner with batch processing**

## Performance

- **Duration:** 6 min
- **Started:** 2026-02-24T03:10:21Z
- **Completed:** 2026-02-24T03:16:11Z
- **Tasks:** 2
- **Files modified:** 3

## Accomplishments
- Core Dispatcher routes jobs to registered handlers by handlerRef with non-blocking Dispatch; fails immediately with dead-letter if no handler registered
- Automatic heartbeat goroutine sends periodic DB updates while handler runs; timeout enforced via context.WithTimeout with context cancellation
- Full retry engine integration: evaluates ShouldRetry policy on handler failure, schedules retry with ComputeRetryDelay backoff, or dead-letters exhausted/fail-fast/dead-letter-only jobs
- RecoveryScanner handles partition failover: finds stale running jobs (expired heartbeats) and re-dispatches orphaned queued jobs in batches with pauses
- 17 new unit tests covering success, no-handler, retry, exhausted, fail-fast, dead-letter-only, timeout, panic recovery, concurrency limit, per-tenant limit, recovery scanner, graceful shutdown, thread safety

## Task Commits

Each task was committed atomically:

1. **Task 1: Implement Dispatcher** - `72795ea` (feat)
2. **Task 2: Recovery scanner and unit tests** - `ce19260` (feat)

## Files Created/Modified
- `internal/dispatch/dispatcher.go` - Core Dispatcher with handler registry, Dispatch, executeJob, heartbeat loop, processResult, handleSuccess/Retry/DeadLetter, Stop
- `internal/dispatch/recovery.go` - RecoveryScanner with ScanPartitions, failStaleRunningJobs, reDispatchQueuedJobs, RunPeriodic with startup jitter
- `internal/dispatch/dispatcher_test.go` - 17 unit tests with mock JobStore, RunStore, DeadLetterStore, TxBeginner; waitForCondition async helper

## Decisions Made
- DispatchRequest struct wraps domain.Job with RetryConfig (json.RawMessage), HandlerRef, and MaxConcurrent to avoid schema changes to the jobs table -- materializer passes these from ScheduleDefinition
- Heartbeat goroutine per-job sends UpdateHeartbeat on configured interval; ExtendTimeout requests are logged but not enforced as hard deadline changes in Phase 5 (Phase 7 will support full extension via WebSocket)
- processResult re-queries ListByJobID for accurate attempt count rather than trusting in-memory state, ensuring consistency between runs table and retry decisions
- failJobNoHandler transitions running -> failed -> dead_lettered with no run record, since no handler means no execution attempt occurred
- Recovery scanner processes batches with configurable pause (100ms default) to prevent retry storm on node failure recovery (RESEARCH.md Pitfall 2)
- RunPeriodic adds random 0-10s jitter before first scan per RESEARCH.md recommendation to prevent all nodes scanning simultaneously after cluster restart

## Deviations from Plan

None - plan executed exactly as written.

## Issues Encountered

None.

## User Setup Required

None - no external service configuration required.

## Next Phase Readiness
- Dispatcher is ready for integration with the Materializer (plan 05-04 will wire Dispatch call after job creation)
- RecoveryScanner is ready for integration with PartitionManager (called on partition acquisition)
- Handler interface enables application code to register custom job executors
- All interfaces (JobStore, RunStore, DeadLetterStore, TxBeginner) align with existing repository implementations

## Self-Check: PASSED

- All 3 created files verified on disk
- All 2 commits (72795ea, ce19260) verified in git log

---
*Phase: 05-job-execution*
*Completed: 2026-02-24*
