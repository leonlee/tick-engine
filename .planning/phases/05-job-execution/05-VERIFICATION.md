---
phase: 05-job-execution
verified: 2026-02-24T12:00:00Z
status: gaps_found
score: 11/12 must-haves verified
gaps:
  - truth: "Recovery scan finds stale running jobs and orphaned queued jobs on newly-acquired partitions"
    status: partial
    reason: "Recovery re-dispatch uses job.PartitionKey as a proxy for handler_ref (fallback noted in code comment). domain.Job has no HandlerRef field and ClaimQueuedJobs does not select the handler_ref DB column. Re-dispatched jobs will always fail with 'no handler registered' unless the PartitionKey happens to equal the handlerRef string."
    artifacts:
      - path: "internal/dispatch/recovery.go"
        issue: "Line 187: HandlerRef: job.PartitionKey -- comment says 'handler_ref would be looked up from schedule in production', meaning the field is currently wrong"
      - path: "internal/domain/job.go"
        issue: "domain.Job struct has no HandlerRef field; handler_ref DB column added in migration but not projected onto domain type"
      - path: "internal/repository/job.go"
        issue: "ClaimQueuedJobs RETURNING clause does not include handler_ref column (line 116-119)"
    missing:
      - "Add HandlerRef string field to domain.Job struct"
      - "Add handler_ref to ClaimQueuedJobs RETURNING clause and scanJobRow scanner"
      - "Update recovery.go to use job.HandlerRef instead of job.PartitionKey"
human_verification:
  - test: "Confirm end-to-end job execution with a real registered handler"
    expected: "Materializer creates job, dispatcher routes to handler, run record inserted, job transitions to succeeded"
    why_human: "Requires live database with migrations applied; cannot verify actual DB state transitions programmatically"
  - test: "Confirm dead-letter replay creates a new job and the new job can be dispatched"
    expected: "POST /v1/dead-letters/{id}/replay returns 201 with new job; new job reaches handler"
    why_human: "Requires live HTTP server + database"
---

# Phase 5: Job Execution Verification Report

**Phase Goal:** Jobs are claimed and executed by distributed workers with at-least-once delivery, configurable retries, timeout enforcement, and dead-letter handling
**Verified:** 2026-02-24T12:00:00Z
**Status:** gaps_found
**Re-verification:** No — initial verification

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
| 12 | Recovery scan finds stale running jobs and orphaned queued jobs on newly-acquired partitions | PARTIAL | `RecoveryScanner.ScanPartitions` correctly finds stale jobs and timeouts them. Re-dispatch of queued jobs is BROKEN: uses `job.PartitionKey` as `HandlerRef` instead of the actual `handler_ref` value (domain.Job lacks the field). |

**Score:** 11/12 truths verified

### Required Artifacts

| Artifact | Expected | Status | Details |
|----------|----------|--------|---------|
| `internal/storage/migrations/20260224100001_add_job_execution_columns.sql` | Schema changes: last_heartbeat_at, handler_ref, replay_of, expires_at, 5 indexes | VERIFIED | All 3 columns, 5 indexes present with reversible Down migration |
| `internal/dispatch/handler.go` | Handler interface, HandleFunc adapter, Result type | VERIFIED | Exports Handler, HandleFunc, Result |
| `internal/dispatch/context.go` | JobContext with ExtendTimeout | VERIFIED | Exports JobContext, NewJobContext, ExtendTimeout |
| `internal/dispatch/retry.go` | RetryPolicy, ParseRetryPolicy, DefaultRetryPolicy, ComputeRetryDelay, ShouldRetry | VERIFIED | All 5 exports present; uses encoding/json and math/rand/v2 |
| `internal/dispatch/retry_test.go` | TDD tests covering all failure modes, backoff, retry window | VERIFIED | 341 lines, 4 test functions with table-driven subtests (20+ cases) |
| `internal/repository/job.go` | Extended with ClaimQueuedJobs, CompleteJob, FailJob, RetryJob, TimeoutJob, DeadLetterJob, UpdateHeartbeat, CountRunningForTenant, FindStaleRunningJobs | VERIFIED | All 9 methods on interface and implementation |
| `internal/repository/run.go` | RunRepository with InsertRun, CompleteRun, FailRun, ListByJobID | VERIFIED | All 4 methods with correct INSERT INTO runs |
| `internal/repository/dead_letter.go` | DeadLetterRepository with InsertInTx, GetByID, ListForTenant, ReplayInTx, DeleteExpired | VERIFIED | All 5 methods; ReplayInTx uses INSERT INTO jobs with fresh idempotency key |
| `internal/dispatch/dispatcher.go` | Core Dispatcher with Register, Dispatch, Start, Stop, handler registry, heartbeat, retry, dead-letter | VERIFIED | All methods present; goroutine-per-job with semaphore, sync.Map for active jobs |
| `internal/dispatch/dispatcher_test.go` | Unit tests: success, no-handler, retry, exhausted, fail-fast, dead-letter-only, timeout, panic, concurrency limit, recovery scanner | VERIFIED | 927 lines, 17 tests — all pass |
| `internal/dispatch/recovery.go` | RecoveryScanner with ScanPartitions, RunPeriodic | PARTIAL | ScanPartitions correctly fails stale jobs; re-dispatch is broken (uses PartitionKey as HandlerRef proxy) |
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
| `internal/repository/dead_letter.go` | `internal/repository/job.go` | ReplayInTx inserts new job with INSERT INTO jobs | WIRED | INSERT INTO jobs at line 198 |
| `internal/repository/run.go` | `runs` table | Execution attempt tracking via INSERT INTO runs | WIRED | `INSERT INTO runs` at line 45 |
| `internal/scheduler/materializer.go` | `internal/dispatch/dispatcher.go` | Materializer calls Dispatcher.Dispatch after job insert | WIRED | `m.dispatcher.Dispatch(ctx, job, def.HandlerRef, def.RetryConfig)` after `tx.Commit` |
| `cmd/tick-engine/main.go` | `internal/dispatch/dispatcher.go` | main.go creates and wires Dispatcher | WIRED | `dispatch.NewDispatcher(...)` at line 119 |
| `internal/api/handler/dead_letter.go` | `internal/service/dead_letter.go` | HTTP handlers delegate to dead-letter service | WIRED | `h.service.List`, `h.service.GetByID`, `h.service.Replay`, `h.service.BulkReplay` |
| `internal/dispatch/recovery.go` | `domain.Job.HandlerRef` | Re-dispatch uses HandlerRef from claimed job | NOT WIRED | Uses `job.PartitionKey` as proxy; domain.Job has no HandlerRef field; handler_ref DB column not projected |

### Requirements Coverage

| Requirement | Source Plan | Description | Status | Evidence |
|-------------|------------|-------------|--------|----------|
| EXEC-01 | 05-02, 05-03 | System guarantees at-least-once delivery for all scheduled jobs | SATISFIED | ClaimQueuedJobs with FOR UPDATE SKIP LOCKED; RecoveryScanner re-dispatches orphaned jobs; Materializer handoff after commit |
| EXEC-02 | 05-03, 05-04 | Tasks execute across a pool of distributed workers | SATISFIED | Dispatcher with handler registry; goroutine-per-job; wired in main.go; recovery scanner handles partition failover |
| EXEC-03 | 05-01 | Failed tasks retry with configurable backoff, max attempts, jitter, and retry window | SATISFIED | RetryPolicy JSONB parsing; ComputeRetryDelay with full jitter; ShouldRetry with retry window; all tested |
| EXEC-04 | 05-01, 05-03 | System enforces per-task timeout and marks stuck tasks as failed | SATISFIED | context.WithTimeout enforces deadline; timeout tested; RecoveryScanner fails stale running jobs via TimeoutJob |
| EXEC-07 | 05-02, 05-03, 05-04 | Jobs exhausting all retries move to a dead-letter queue for inspection and replay | SATISFIED | DeadLetterRepository.InsertInTx; handleDeadLetter with full history metadata; GET/POST /v1/dead-letters endpoints; DeadLetterService.Replay creates fresh job |
| FAIL-01 | 05-02, 05-03 | Failed jobs automatically retry per their configured retry policy | SATISFIED | handleRetry transitions failed -> queued with retryAt; RetryJob updates scheduled_time; tested |
| FAIL-03 | 05-03, 05-04 | System self-heals on node loss by redistributing partitions and reconciling work | PARTIAL | Stale job detection and timeout: satisfied. Queued job re-dispatch: broken (wrong HandlerRef used) |
| FAIL-05 | 05-01 | Each task defines its own failure policy: retry with backoff, fail-fast, or dead-letter | SATISFIED | Three FailureModes in RetryPolicy; ShouldRetry checks mode first; all three modes tested |

### Anti-Patterns Found

| File | Line | Pattern | Severity | Impact |
|------|------|---------|----------|--------|
| `internal/dispatch/recovery.go` | 187 | `HandlerRef: job.PartitionKey` with comment "handler_ref would be looked up from schedule in production" | WARNING | Recovery re-dispatch will fail for all jobs since the registered handler key won't match PartitionKey (unless they coincidentally match) |
| `internal/domain/job.go` | n/a | Missing `HandlerRef` field despite `handler_ref` DB column being added in migration | WARNING | handler_ref column is orphaned — written at claim time but never read back into domain type |

### Human Verification Required

#### 1. End-to-End Job Execution

**Test:** Start the server, create a schedule with a registered handler, wait for the materializer to create a job, and verify the job transitions to succeeded in the DB.
**Expected:** Job state = succeeded, run record with state = completed, heartbeat_at updated during execution.
**Why human:** Requires live database with migrations applied.

#### 2. Dead-Letter Replay Flow

**Test:** Create a failing job (handler returns error), exhaust retries, verify dead-letter entry in DB, then call POST /v1/dead-letters/{id}/replay.
**Expected:** New job created with fresh idempotency key in queued state; original dead-letter entry updated.
**Why human:** Requires live HTTP server + database + registered handler.

### Gaps Summary

**1 gap blocking full goal achievement:**

**Recovery re-dispatch uses wrong HandlerRef.** The `handler_ref` DB column was added to the `jobs` table in the migration (Plan 01) and the `handler_ref` value is correctly stored when jobs are created by the Materializer (via the `jobs.handler_ref` column). However:
- `domain.Job` struct has no `HandlerRef` field
- `ClaimQueuedJobs` does not include `handler_ref` in its RETURNING clause
- `recovery.go` falls back to `job.PartitionKey` as a proxy, explicitly noted as wrong in a code comment

The consequence: when the recovery scanner re-dispatches queued jobs from a dead node's partitions (the FAIL-03 use case), every job will receive `Dispatch` with the wrong handlerRef. The Dispatcher will find no registered handler and will immediately dead-letter the job. This defeats the purpose of recovery re-dispatch.

**Fix required:** Add `HandlerRef string` to `domain.Job`, add `handler_ref` to `ClaimQueuedJobs` RETURNING clause and `scanJobRow`, and update `recovery.go` to use `job.HandlerRef`.

This is scoped and mechanical — the infrastructure (DB column, migration, Dispatcher routing) is all correct. Only the data flow from DB through domain type into the recovery re-dispatch is broken.

---

_Verified: 2026-02-24T12:00:00Z_
_Verifier: Claude (gsd-verifier)_
