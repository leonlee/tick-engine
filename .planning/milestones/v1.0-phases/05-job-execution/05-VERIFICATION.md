---
phase: 05-job-execution
verified: 2026-02-24T13:25:30Z
status: human_needed
score: 12/12 must-haves verified
re_verification:
  previous_status: gaps_found
  previous_score: 11/12
  gaps_closed:
    - "Recovery scanner re-dispatches queued jobs with the correct handler_ref from the DB (job.HandlerRef), not the proxy job.PartitionKey"
    - "domain.Job.HandlerRef field added between PartitionKey and State"
    - "ClaimQueuedJobs RETURNING clause includes handler_ref; scanJobRow scans it into job.HandlerRef"
    - "FindStaleRunningJobs SELECT includes handler_ref"
    - "InsertInTx writes handler_ref to jobs table at creation"
    - "Workaround comment removed from recovery.go line 187"
    - "TestRecoveryScanner_ReDispatchesQueuedJobs updated to register handlers by HandlerRef not PartitionKey"
  gaps_remaining: []
  regressions: []
human_verification:
  - test: "Confirm end-to-end job execution with a real registered handler"
    expected: "Materializer creates job, dispatcher routes to handler, run record inserted, job transitions to succeeded"
    why_human: "Requires live database with migrations applied; cannot verify actual DB state transitions programmatically"
  - test: "Confirm dead-letter replay creates a new job and the new job can be dispatched"
    expected: "POST /v1/dead-letters/{id}/replay returns 201 with new job; new job reaches handler"
    why_human: "Requires live HTTP server + database"
  - test: "Confirm recovery re-dispatch works end-to-end after a node failure simulation"
    expected: "Queued jobs from dead partition are claimed by recovery scanner; dispatched with correct handlerRef; handlers execute and jobs transition to succeeded"
    why_human: "Requires live database, registered handlers, and simulated node partition acquisition"
---

# Phase 5: Job Execution Verification Report

**Phase Goal:** Jobs are claimed and executed by distributed workers with at-least-once delivery, configurable retries, timeout enforcement, and dead-letter handling
**Verified:** 2026-02-24T13:25:30Z
**Status:** human_needed
**Re-verification:** Yes — after gap closure (plan 05-05)

## Goal Achievement

### Observable Truths

| # | Truth | Status | Evidence |
|---|-------|--------|----------|
| 1 | RetryPolicy can be parsed from ScheduleDefinition.RetryConfig JSONB with sensible defaults | VERIFIED | `internal/dispatch/retry.go`: `ParseRetryPolicy` fills defaults for nil/empty/null/invalid/partial JSON. 8 table-driven tests pass. |
| 2 | Exponential backoff with full jitter produces delays in [0, min(maxDelay, baseDelay * 2^attempt)) | VERIFIED | `ComputeRetryDelay` uses iterative doubling with clamping and `rand.Int64N`. 5 test cases run 100 iterations each to confirm range. |
| 3 | Three failure modes (retry_with_backoff, fail_fast, dead_letter_only) are represented and correctly control retry eligibility | VERIFIED | `ShouldRetry` checks `FailureMode` first. All three modes tested in retry_test.go and dispatcher_test.go. |
| 4 | Retry window expiry prevents further retries even when max attempts remain | VERIFIED | `ShouldRetry` checks `RetryWindowMs > 0` and returns false with "retry window expired" reason. |
| 5 | Handler interface follows http.Handler pattern with Execute(ctx, job) Result | VERIFIED | `internal/dispatch/handler.go`: `Handler` interface, `HandleFunc` adapter, `Result` struct all present. |
| 6 | Job context supports ExtendTimeout for long-running handlers | VERIFIED | `internal/dispatch/context.go`: `JobContext.ExtendTimeout` uses non-blocking channel send. |
| 7 | Queued jobs can be claimed atomically using CTE + FOR UPDATE SKIP LOCKED with no contention | VERIFIED | `internal/repository/job.go` line 98-140: `ClaimQueuedJobs` uses CTE with `FOR UPDATE SKIP LOCKED`. Sets `last_heartbeat_at = NOW()` during claim. |
| 8 | Job state transitions (complete, fail, retry, dead-letter, timeout) are persisted correctly | VERIFIED | All 7 transition methods on `pgxJobRepository` present with `WHERE state = '...'` guards and `version = version + 1`. |
| 9 | Dispatcher routes jobs to registered handlers by handlerRef, failing immediately if no handler is registered | VERIFIED | `Dispatch()` does handler registry lookup first; `failJobNoHandler()` transitions job to failed -> dead_lettered synchronously. Test `TestDispatch_NoHandler` passes. |
| 10 | Automatic heartbeats are sent while handler runs; handler receives context cancelled on timeout | VERIFIED | `heartbeatLoop` goroutine sends `UpdateHeartbeat` on ticker. `context.WithTimeout` cancels on deadline. `TestDispatch_Timeout` and `TestDispatch_Success` (heartbeat count check) pass. |
| 11 | On handler failure, Dispatcher evaluates retry policy: retry-eligible jobs go back to queued, exhausted jobs are dead-lettered | VERIFIED | `processResult` calls `ShouldRetry` then routes to `handleRetry` or `handleDeadLetter`. Tests for retry, exhausted, fail_fast, dead_letter_only all pass. |
| 12 | Recovery scan finds stale running jobs and orphaned queued jobs on newly-acquired partitions | VERIFIED | `RecoveryScanner.ScanPartitions` correctly finds stale jobs and times them out. Re-dispatch now uses `job.HandlerRef` (from DB via `ClaimQueuedJobs` -> `scanJobRow`). `TestRecoveryScanner_ReDispatchesQueuedJobs` passes: handlers registered by HandlerRef string ("test-handler-1", "test-handler-2"), jobs dispatched and completed successfully. |

**Score:** 12/12 truths verified

### Required Artifacts

| Artifact | Expected | Status | Details |
|----------|----------|--------|---------|
| `internal/storage/migrations/20260224100001_add_job_execution_columns.sql` | Schema changes: last_heartbeat_at, handler_ref, replay_of, expires_at, 5 indexes | VERIFIED | All 3 columns, 5 indexes present with reversible Down migration |
| `internal/dispatch/handler.go` | Handler interface, HandleFunc adapter, Result type | VERIFIED | Exports Handler, HandleFunc, Result |
| `internal/dispatch/context.go` | JobContext with ExtendTimeout | VERIFIED | Exports JobContext, NewJobContext, ExtendTimeout |
| `internal/dispatch/retry.go` | RetryPolicy, ParseRetryPolicy, DefaultRetryPolicy, ComputeRetryDelay, ShouldRetry | VERIFIED | All 5 exports present; uses encoding/json and math/rand/v2 |
| `internal/dispatch/retry_test.go` | TDD tests covering all failure modes, backoff, retry window | VERIFIED | 341 lines, 4 test functions with table-driven subtests (20+ cases) |
| `internal/repository/job.go` | Extended with ClaimQueuedJobs, CompleteJob, FailJob, RetryJob, TimeoutJob, DeadLetterJob, UpdateHeartbeat, CountRunningForTenant, FindStaleRunningJobs; handler_ref in all SQL paths | VERIFIED | All 9 methods present; handler_ref in INSERT (InsertInTx), RETURNING (ClaimQueuedJobs), SELECT (FindStaleRunningJobs), and scanJobRow scan |
| `internal/repository/run.go` | RunRepository with InsertRun, CompleteRun, FailRun, ListByJobID | VERIFIED | All 4 methods with correct INSERT INTO runs |
| `internal/repository/dead_letter.go` | DeadLetterRepository with InsertInTx, GetByID, ListForTenant, ReplayInTx, DeleteExpired | VERIFIED | All 5 methods; ReplayInTx uses INSERT INTO jobs with fresh idempotency key |
| `internal/dispatch/dispatcher.go` | Core Dispatcher with Register, Dispatch, Start, Stop, handler registry, heartbeat, retry, dead-letter | VERIFIED | All methods present; goroutine-per-job with semaphore, sync.Map for active jobs |
| `internal/dispatch/dispatcher_test.go` | Unit tests: success, no-handler, retry, exhausted, fail-fast, dead-letter-only, timeout, panic, concurrency limit, recovery scanner | VERIFIED | 17 tests — all pass; recovery test updated to use HandlerRef not PartitionKey |
| `internal/dispatch/recovery.go` | RecoveryScanner with ScanPartitions, RunPeriodic; re-dispatch uses job.HandlerRef | VERIFIED | ScanPartitions correctly fails stale jobs; re-dispatch uses `job.HandlerRef` at line 187; no proxy comment or PartitionKey fallback remains |
| `internal/domain/job.go` | Job struct with HandlerRef field between PartitionKey and State | VERIFIED | `HandlerRef string` field at line 40 with comment "Denormalized from schedule_definitions for Dispatcher routing" |
| `internal/service/dead_letter.go` | DeadLetterService with GetByID, List, Replay, BulkReplay | VERIFIED | All 4 methods; Replay generates fresh idempotency key; BulkReplay uses per-entry transactions |
| `internal/api/handler/dead_letter.go` | HTTP handlers: GET /v1/dead-letters, GET /v1/dead-letters/{id}, POST /v1/dead-letters/{id}/replay, POST /v1/dead-letters/replay | VERIFIED | All 4 endpoints present; delegates to DeadLetterService |
| `internal/scheduler/materializer.go` | Updated with Dispatcher handoff after job creation | VERIFIED | `dispatcher.Dispatch` called after `tx.Commit` (line 302), nil-safe |
| `internal/config/config.go` | DispatcherConfig with 7 settings, defaults, validation, env overrides | VERIFIED | DispatcherConfig struct, defaults in applyDefaults(), validation, "dispatcher" in env prefix list |
| `cmd/tick-engine/main.go` | Full lifecycle with dispatch.NewDispatcher, RecoveryScanner, dead-letter API, shutdown ordering | VERIFIED | dispatch.NewDispatcher called, recoveryScanner wired, RegisterDeadLetterRoutes called, shutdown: HTTP -> Materializer -> Dispatcher |

### Key Link Verification

| From | To | Via | Status | Details |
|------|----|-----|--------|---------|
| `internal/dispatch/retry.go` | `encoding/json` | `ParseRetryPolicy` unmarshals JSONB | WIRED | `json.Unmarshal` on line 45 |
| `internal/dispatch/retry.go` | `math/rand/v2` | `ComputeRetryDelay` uses `rand.Int64N` for full jitter | WIRED | `rand.Int64N(int64(exp))` on line 97 |
| `internal/dispatch/dispatcher.go` | `internal/dispatch/handler.go` | Handler registry maps handlerRef to Handler interface | WIRED | `handlers[handlerRef]` map at line 135/156 |
| `internal/dispatch/dispatcher.go` | `internal/dispatch/retry.go` | `ShouldRetry` called on handler failure | WIRED | `ShouldRetry(policy, attempt, ...)` on line 425 |
| `internal/dispatch/dispatcher.go` | `internal/repository/job.go` | Repository methods for state transitions and heartbeat | WIRED | `CompleteJob`, `FailJob`, `RetryJob`, `DeadLetterJob`, `UpdateHeartbeat` all called |
| `internal/dispatch/recovery.go` | `internal/repository/job.go` | FindStaleRunningJobs and ClaimQueuedJobs for recovery | WIRED | Both called at lines 98 and 170 |
| `internal/dispatch/recovery.go` | `domain.Job.HandlerRef` | Re-dispatch uses HandlerRef from claimed job | WIRED | Line 187: `HandlerRef: job.HandlerRef` — proxy removed; field populated from DB via scanJobRow |
| `internal/repository/job.go` | `domain.Job.HandlerRef` | scanJobRow scans handler_ref into job.HandlerRef | WIRED | `&job.HandlerRef` in rows.Scan at line 312; column order comment updated |
| `internal/repository/job.go` | `jobs.handler_ref` column | InsertInTx writes handler_ref at job creation | WIRED | `job.HandlerRef` as `$8` parameter in INSERT at line 84 |
| `internal/repository/dead_letter.go` | `internal/repository/job.go` | ReplayInTx inserts new job with INSERT INTO jobs | WIRED | INSERT INTO jobs at line 198 |
| `internal/repository/run.go` | `runs` table | Execution attempt tracking via INSERT INTO runs | WIRED | `INSERT INTO runs` at line 45 |
| `internal/scheduler/materializer.go` | `internal/dispatch/dispatcher.go` | Materializer calls Dispatcher.Dispatch after job insert | WIRED | `m.dispatcher.Dispatch(ctx, job, def.HandlerRef, def.RetryConfig)` after `tx.Commit` |
| `cmd/tick-engine/main.go` | `internal/dispatch/dispatcher.go` | main.go creates and wires Dispatcher | WIRED | `dispatch.NewDispatcher(...)` at line 119 |
| `internal/api/handler/dead_letter.go` | `internal/service/dead_letter.go` | HTTP handlers delegate to dead-letter service | WIRED | `h.service.List`, `h.service.GetByID`, `h.service.Replay`, `h.service.BulkReplay` |

### Requirements Coverage

| Requirement | Source Plan | Description | Status | Evidence |
|-------------|------------|-------------|--------|----------|
| EXEC-01 | 05-02, 05-03, 05-05 | System guarantees at-least-once delivery for all scheduled jobs | SATISFIED | ClaimQueuedJobs with FOR UPDATE SKIP LOCKED; RecoveryScanner re-dispatches orphaned jobs with correct HandlerRef; Materializer handoff after commit |
| EXEC-02 | 05-03, 05-04 | Tasks execute across a pool of distributed workers | SATISFIED | Dispatcher with handler registry; goroutine-per-job; wired in main.go; recovery scanner handles partition failover |
| EXEC-03 | 05-01 | Failed tasks retry with configurable backoff, max attempts, jitter, and retry window | SATISFIED | RetryPolicy JSONB parsing; ComputeRetryDelay with full jitter; ShouldRetry with retry window; all tested |
| EXEC-04 | 05-01, 05-03 | System enforces per-task timeout and marks stuck tasks as failed | SATISFIED | context.WithTimeout enforces deadline; timeout tested; RecoveryScanner fails stale running jobs via TimeoutJob |
| EXEC-07 | 05-02, 05-03, 05-04 | Jobs exhausting all retries move to a dead-letter queue for inspection and replay | SATISFIED | DeadLetterRepository.InsertInTx; handleDeadLetter with full history metadata; GET/POST /v1/dead-letters endpoints; DeadLetterService.Replay creates fresh job |
| FAIL-01 | 05-02, 05-03 | Failed jobs automatically retry per their configured retry policy | SATISFIED | handleRetry transitions failed -> queued with retryAt; RetryJob updates scheduled_time; tested |
| FAIL-03 | 05-03, 05-04, 05-05 | System self-heals on node loss by redistributing partitions and reconciling work | SATISFIED | Stale job detection and timeout working; queued job re-dispatch now uses job.HandlerRef from DB; TestRecoveryScanner_ReDispatchesQueuedJobs passes with real handler routing |
| FAIL-05 | 05-01 | Each task defines its own failure policy: retry with backoff, fail-fast, or dead-letter | SATISFIED | Three FailureModes in RetryPolicy; ShouldRetry checks mode first; all three modes tested |

### Anti-Patterns Found

| File | Line | Pattern | Severity | Impact |
|------|------|---------|----------|--------|
| None | - | - | - | All previously identified anti-patterns have been resolved |

### Human Verification Required

#### 1. End-to-End Job Execution

**Test:** Start the server, create a schedule with a registered handler, wait for the materializer to create a job, and verify the job transitions to succeeded in the DB.
**Expected:** Job state = succeeded, run record with state = completed, heartbeat_at updated during execution.
**Why human:** Requires live database with migrations applied.

#### 2. Dead-Letter Replay Flow

**Test:** Create a failing job (handler returns error), exhaust retries, verify dead-letter entry in DB, then call POST /v1/dead-letters/{id}/replay.
**Expected:** New job created with fresh idempotency key in queued state; original dead-letter entry updated.
**Why human:** Requires live HTTP server + database + registered handler.

#### 3. Recovery Re-Dispatch End-to-End

**Test:** Start two nodes, register handlers on both, let node A create jobs (queued in its partitions), kill node A, let node B acquire A's partitions and run the recovery scanner.
**Expected:** Recovery scanner claims queued jobs from A's partitions, dispatches with correct HandlerRef, jobs execute and reach succeeded state on node B.
**Why human:** Requires live database, multi-node setup, partition lease acquisition simulation, and registered handlers; cannot verify actual cross-node failover programmatically.

### Gaps Summary

**No gaps remain.** All 12 observable truths are verified. The single gap from the initial verification (recovery re-dispatch using `job.PartitionKey` as a proxy for `HandlerRef`) is fully closed by plan 05-05:

- `domain.Job.HandlerRef string` field added at line 40
- `handler_ref` included in `InsertInTx` INSERT, `ClaimQueuedJobs` RETURNING, `FindStaleRunningJobs` SELECT, and `scanJobRow` scan
- `recovery.go` line 187 uses `job.HandlerRef` — proxy and workaround comment removed
- `TestRecoveryScanner_ReDispatchesQueuedJobs` verifies handlers are resolved by `HandlerRef` ("test-handler-1", "test-handler-2"), not `PartitionKey`
- All 7 test packages pass; `go build ./...` clean

The phase goal is achieved in code. Three human verification items remain that require a live database and running service to confirm end-to-end runtime behavior.

---

_Verified: 2026-02-24T13:25:30Z_
_Verifier: Claude (gsd-verifier)_
