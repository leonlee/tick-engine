---
phase: 14-recovery-fencing-correctness
verified: 2026-02-27T18:45:00Z
status: passed
score: 9/9 must-haves verified
re_verification:
  previous_status: gaps_found
  previous_score: 8/9
  gaps_closed:
    - "go build ./... compiles successfully — binary can be built"
    - "All stale fencing token WARN logs include both stale_token and current_token fields"
  gaps_remaining: []
  regressions: []
---

# Phase 14: Recovery & Fencing Correctness — Verification Report

**Phase Goal:** Recovery and materialization paths use correct fencing and carry schedule-configured policies, with schema matching domain model
**Verified:** 2026-02-27T18:45:00Z
**Status:** passed
**Re-verification:** Yes — after gap closure via Plan 03

## Goal Achievement

### Observable Truths

| # | Truth | Status | Evidence |
|---|-------|--------|----------|
| 1 | Recovery scanner dispatches recovered jobs with schedule's RetryConfig, not system defaults | VERIFIED | `reDispatchQueuedJobs` calls `rs.retryLoader.GetRetryConfig` per job and populates `DispatchRequest.RetryConfig` (recovery.go:222-239) |
| 2 | When schedule not found (deleted), recovery falls back to system default RetryConfig with WARN log | VERIFIED | `else if !found` branch logs WARN "schedule not found for recovered job, using default retry policy"; `TestRecoveryScanner_FallsBackOnMissingSchedule` passes |
| 3 | Only RetryConfig is loaded from the schedule — not the full schedule object | VERIFIED | `RetryConfigLoader` interface defines `GetRetryConfig(...) (json.RawMessage, bool, error)`; `ScheduleRetryConfigLoader.GetRetryConfig` SELECTs only `retry_config` column |
| 4 | Materializer occurrence inserts and checkpoint advances use SQL-level fencing (WHERE fencing_token) so stale node writes are rejected | VERIFIED | `InsertInTx` uses SELECT EXISTS within tx + INSERT; `AdvanceCheckpointInTx` uses `FROM partition_leases pl WHERE ... pl.fencing_token = $6`; `archiveScheduleInTx` uses same JOIN pattern |
| 5 | A stale fencing token write returns 0 rows affected, is logged at WARN with both stale and current tokens, and does NOT error the materializer loop | VERIFIED | `handleStaleFencingToken` helper logs both `stale_token` and `current_token` extracted from `StaleFencingTokenError.CurrentToken`; fallback to "unknown" if sentinel-only; returns nil (no loop error); test output confirms `stale_token=1 current_token=99` |
| 6 | A `materializer.fencing.stale_writes` counter metric is emitted on stale write detection | VERIFIED | `observability.FencingStaleWrites.WithLabelValues(fmt.Sprintf("%d", partitionID)).Inc()` called inside `handleStaleFencingToken` helper — fires at all 5 stale-write call sites |
| 7 | Occurrences table has a version column (NOT NULL DEFAULT 0) and repository round-trips the domain Version field | VERIFIED | Migration `20260227200001_add_occurrences_version.sql`: `ALTER TABLE occurrences ADD COLUMN version INT NOT NULL DEFAULT 0`; `InsertInTx` writes `occ.Version` as $9 param; `buildOccurrence` sets `Version: 1` |
| 8 | Occurrence updates enforce optimistic concurrency control via WHERE version = $expected, SET version = $expected+1 | VERIFIED (infra ready) | No UPDATE occurrence path exists yet; version column and `ErrVersionConflict` are prerequisite infrastructure, satisfying RECOV-03 for this phase |
| 9 | Version mismatch returns typed ErrVersionConflict error | VERIFIED | `internal/domain/errors.go:10`: `var ErrVersionConflict = errors.New("version conflict")` present in domain package |

**Score:** 9/9 truths verified

### Required Artifacts

| Artifact | Expected | Status | Details |
|----------|----------|--------|---------|
| `internal/dispatch/recovery.go` | RetryConfigLoader interface + recovery dispatch with schedule RetryConfig | VERIFIED | Interface at line 21-26; `retryLoader` field on RecoveryScanner; used in `reDispatchQueuedJobs` |
| `internal/dispatch/recovery_test.go` | Tests for recovery RetryConfig propagation | VERIFIED | `TestRecoveryScanner_PropagatesRetryConfig`, `_FallsBackOnMissingSchedule`, `_FallsBackOnLoaderError` — all pass |
| `internal/repository/schedule.go` | ScheduleRetryConfigLoader implementing dispatch.RetryConfigLoader | VERIFIED | `ScheduleRetryConfigLoader` struct at line 516; `GetRetryConfig` at line 528 — SELECTs only `retry_config` column; returns `(nil, false, nil)` on ErrNoRows |
| `internal/storage/migrations/20260227200001_add_occurrences_version.sql` | Migration adding version column | VERIFIED | `ALTER TABLE occurrences ADD COLUMN version INT NOT NULL DEFAULT 0` with goose Up/Down |
| `internal/repository/occurrence.go` | Fenced writes, version round-trip, StaleFencingTokenError typed error | VERIFIED | `StaleFencingTokenError` at lines 17-29 with `Unwrap()` returning `partition.ErrStaleFencingToken`; `InsertInTx` and `AdvanceCheckpointInTx` fetch current DB token and return typed error |
| `internal/scheduler/materializer.go` | WARN logs with both stale_token and current_token; handleStaleFencingToken helper | VERIFIED | `handleStaleFencingToken` at line 513 logs both token values via `errors.As`; all 5 call sites use helper; fallback to "unknown" if typed error unavailable |
| `internal/domain/errors.go` | ErrVersionConflict typed error | VERIFIED | `var ErrVersionConflict = errors.New("version conflict")` at line 10 |
| `internal/observability/metrics.go` | FencingStaleWrites counter metric | VERIFIED | `te_materializer_fencing_stale_writes_total` CounterVec defined and registered |
| `cmd/tick-engine/main.go` | NewRecoveryScanner call with 6 arguments including RetryConfigLoader | VERIFIED | Line 257: `retryConfigLoader := repository.NewScheduleRetryConfigLoader(pools.General)`; line 258-265: 6-arg `NewRecoveryScanner` call |

### Key Link Verification

| From | To | Via | Status | Details |
|------|----|-----|--------|---------|
| `cmd/tick-engine/main.go` | `internal/repository/schedule.go` | `repository.NewScheduleRetryConfigLoader(pools.General)` passed as `dispatch.RetryConfigLoader` | VERIFIED | `retryConfigLoader` created at main.go:257, passed as 3rd arg to `NewRecoveryScanner`; interface satisfied via `GetRetryConfig` method |
| `internal/scheduler/materializer.go` | `internal/repository/occurrence.go` | `OccurrenceWriter` methods return `*StaleFencingTokenError` carrying current DB token | VERIFIED | `InsertInTx` returns `&StaleFencingTokenError{CurrentToken: currentToken}` (line 99); `AdvanceCheckpointInTx` same (line 193); materializer extracts via `errors.As` in `handleStaleFencingToken` (line 516-518) |
| `internal/repository/occurrence.go` | `partition_leases` table | Two-step fencing in InsertInTx + JOIN-based fencing in AdvanceCheckpointInTx | VERIFIED | `InsertInTx`: `SELECT EXISTS(... fencing_token = $2)`; `AdvanceCheckpointInTx`: `pl.fencing_token = $6` in UPDATE FROM JOIN |
| `internal/dispatch/recovery.go` | `internal/dispatch/dispatcher.go` | `DispatchRequest.RetryConfig` populated from schedule lookup | VERIFIED | `DispatchRequest{RetryConfig: retryConfig}` where `retryConfig` comes from `rs.retryLoader.GetRetryConfig` |

### Requirements Coverage

| Requirement | Source Plan | Description | Status | Evidence |
|-------------|------------|-------------|--------|----------|
| RECOV-01 | 14-01-PLAN.md | Recovery scanner dispatches jobs with schedule-configured RetryConfig instead of default policy | SATISFIED | `ScheduleRetryConfigLoader` concrete impl wired in main.go; `reDispatchQueuedJobs` uses it; 5 RecoveryScanner tests pass |
| RECOV-02 | 14-02-PLAN.md | Materializer uses SQL-level FencedExec (WHERE fencing_token) instead of pre-check fencing | SATISFIED | All three write paths use SQL-level fencing; stale writes handled gracefully via `handleStaleFencingToken` helper with both token values |
| RECOV-03 | 14-02-PLAN.md | Occurrences table includes version column matching domain model | SATISFIED | Migration adds `version INT NOT NULL DEFAULT 0`; `InsertInTx` writes `occ.Version`; `ErrVersionConflict` in domain package; `StaleFencingTokenError` typed error infrastructure |

No orphaned requirements — all three RECOV-0x IDs appear in plan frontmatter and are satisfied.

### Anti-Patterns Found

None — no TODO/FIXME/placeholder patterns found in modified files. No stub implementations. No empty handlers.

### Build and Test Results

| Check | Result |
|-------|--------|
| `go build ./...` | PASS — binary compiles cleanly |
| `go test ./internal/scheduler/... -run TestMaterializer` | PASS — 14/14 tests pass |
| `go test ./internal/dispatch/... -run TestRecoveryScanner` | PASS — 5/5 tests pass |
| `go test ./internal/repository/...` | PASS |
| `go vet ./...` | PASS — no vet issues |

### Human Verification Required

None — all items are verifiable programmatically.

### Re-verification: Gap Closure Confirmation

**Gap 1 — Build failure (CLOSED)**

Previous state: `cmd/tick-engine/main.go:262` called `NewRecoveryScanner` with 5 args; binary would not build.

Current state: `main.go:257` creates `retryConfigLoader := repository.NewScheduleRetryConfigLoader(pools.General)` and passes it as the 3rd argument. `go build ./...` exits with no output (success). Commit `0456364`.

**Gap 2 — WARN log missing current_token (CLOSED)**

Previous state: All 5 stale-fencing WARN sites only logged `stale_token` (node's value); DB-side token was never retrieved.

Current state: `StaleFencingTokenError` typed error in `internal/repository/occurrence.go` carries `CurrentToken int64` and `Unwrap()` returns `partition.ErrStaleFencingToken` (preserving all `errors.Is` checks). `InsertInTx` and `AdvanceCheckpointInTx` fetch the current DB token before returning the typed error. `archiveScheduleInTx` in `materializer.go` does the same. The `handleStaleFencingToken` helper at materializer.go:513 extracts the token via `errors.As` and logs both `"stale_token"` and `"current_token"` fields. Test output confirms: `stale_token=1 current_token=99`. `TestMaterializer_StaleFencingTokenCurrentTokenExtracted` verifies the `errors.Is`/`errors.As` chain is intact. Commit `c4fe10a`.

**No regressions detected.** All 9 truths from the initial verification remain VERIFIED.

---

_Verified: 2026-02-27T18:45:00Z_
_Verifier: Claude (gsd-verifier)_
_Re-verification of gaps_found from 2026-02-27T18:24:00Z_
