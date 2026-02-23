---
phase: 04-occurrence-materialization
verified: 2026-02-23T14:45:00Z
status: passed
score: 4/4 success criteria verified
re_verification: false
---

# Phase 04: Occurrence Materialization Verification Report

**Phase Goal:** The scheduler loop reliably materializes occurrences from schedule definitions and creates jobs, correctly handling timezones, DST transitions, and misfires
**Verified:** 2026-02-23T14:45:00Z
**Status:** passed
**Re-verification:** No — initial verification

---

## Goal Achievement

### Observable Truths (from Phase Success Criteria)

| #   | Truth                                                                                                          | Status     | Evidence                                                                                                                                       |
| --- | -------------------------------------------------------------------------------------------------------------- | ---------- | ---------------------------------------------------------------------------------------------------------------------------------------------- |
| 1   | Cron and interval schedules produce occurrences at correct wall-clock times including across DST transitions    | VERIFIED   | `TestComputeOccurrences_Cron_SpringForward`, `TestComputeOccurrences_Cron_FallBack`, `TestNextIntervalOccurrence_AcrossDSTGap` all PASS         |
| 2   | Configured misfire policy (skip, fire_now, catch_up, next_only, clamp) is applied correctly with grace window  | VERIFIED   | 8 misfire policy tests + `TestMaterializer_MisfireSkip`, `TestMaterializer_MisfireClamp` all PASS                                              |
| 3   | Every materialized job carries a framework-generated idempotency key; duplicate attempts are rejected          | VERIFIED   | `DedupeKey`/`JobIdempotencyKey` in `keys.go`; `ON CONFLICT (dedupe_key) DO NOTHING` and `ON CONFLICT (idempotency_key, schedule_id) DO NOTHING`  |
| 4   | Materialization loop runs continuously, processes all owned partitions, advances next_fire_time after each fire | VERIFIED   | `Materializer.Run` ticker loop in `materializer.go`; `AdvanceCheckpointInTx` called per schedule; wired into `main.go` with `Start`/`Stop`     |

**Score:** 4/4 success criteria verified

---

### Required Artifacts (Three-Level Check)

| Artifact                                                              | Provides                                                                              | Exists | Substantive     | Wired               | Status     |
| --------------------------------------------------------------------- | ------------------------------------------------------------------------------------- | ------ | --------------- | ------------------- | ---------- |
| `internal/scheduler/dst.go`                                           | `IsInDSTGap`, `AdjustForDSTGap`, `IsInFallBackOverlap`, `NextIntervalOccurrence`     | YES    | 115 lines, real | Called by occurrence.go | VERIFIED |
| `internal/scheduler/occurrence.go`                                    | `ComputeOccurrences`, `OccurrenceResult` — cron/interval/one-time with DST           | YES    | 269 lines, real | Called by materializer.go | VERIFIED |
| `internal/scheduler/misfire.go`                                       | `ApplyMisfirePolicy`, `MisfireDecision`, `MisfireAction`, `ActionFire`, `ActionSkip` | YES    | 103 lines, real | Called by materializer.go | VERIFIED |
| `internal/scheduler/materializer.go`                                  | `Materializer`, `NewMaterializer`, `MaterializerConfig` — ticker loop                | YES    | 409 lines, real | Called from main.go  | VERIFIED   |
| `internal/scheduler/materializer_test.go`                             | 9 unit tests with mock dependencies (min 100 lines)                                  | YES    | 738 lines, real | N/A (test file)      | VERIFIED   |
| `internal/repository/occurrence.go`                                   | `OccurrenceRepository`, `NewOccurrenceRepository`, `DueSchedule`                     | YES    | 202 lines, real | Called by materializer.go | VERIFIED |
| `internal/repository/job.go`                                          | `JobRepository`, `NewJobRepository`                                                   | YES    | 53 lines, real  | Called by materializer.go | VERIFIED |
| `internal/repository/keys.go`                                         | `DedupeKey`, `JobIdempotencyKey`                                                      | YES    | 22 lines, real  | Called by materializer.go | VERIFIED |
| `internal/storage/migrations/20260223100000_add_materialization_index.sql` | Composite partial index `idx_schedule_states_partition_due`                     | YES    | 7 lines, valid  | Applied by goose migrations | VERIFIED |
| `cmd/tick-engine/main.go`                                             | Materializer `Start`/`Stop` lifecycle in correct shutdown order                       | YES    | Updated         | Wired (see below)    | VERIFIED   |

---

### Key Link Verification

| From                                   | To                              | Via                                                               | Status   | Evidence                                               |
| -------------------------------------- | ------------------------------- | ----------------------------------------------------------------- | -------- | ------------------------------------------------------ |
| `internal/scheduler/occurrence.go`     | `internal/scheduler/dst.go`     | `IsInDSTGap`, `AdjustForDSTGap`, `NextIntervalOccurrence` calls   | WIRED    | Lines 105, 185, 214 of occurrence.go                   |
| `internal/scheduler/occurrence.go`     | `robfig/cron/v3`                | `cron.NewParser`, `Schedule.Next()`                               | WIRED    | Lines 19-21, 76, 85 of occurrence.go                   |
| `internal/scheduler/materializer.go`   | `internal/scheduler/occurrence.go` | `ComputeOccurrences` calls (lines 173, 362)                    | WIRED    | Two call sites in `processSchedule` and `computeNextFireTime` |
| `internal/scheduler/materializer.go`   | `internal/scheduler/misfire.go` | `ApplyMisfirePolicy` call (line 193)                              | WIRED    | Inner loop of `processSchedule`                        |
| `internal/scheduler/materializer.go`   | `internal/repository/occurrence.go` | `InsertInTx` (line 211), `AdvanceCheckpointInTx` (line 270)   | WIRED    | Both called in per-schedule transaction                |
| `internal/scheduler/materializer.go`   | `internal/repository/job.go`    | `jobWriter.InsertInTx` (line 225)                                 | WIRED    | Called on `ActionFire` decision                        |
| `internal/scheduler/materializer.go`   | `internal/partition/manager.go` | `OwnedPartitions()` (line 126), `FencingToken()` (line 140)      | WIRED    | Called in `tick()` and `processPartition()`            |
| `cmd/tick-engine/main.go`              | `internal/scheduler/materializer.go` | `materializer.Run(ctx)` goroutine (line 117), `materializer.Stop()` (line 159) | WIRED | Correct shutdown order: HTTP -> Materializer -> Lease Manager |
| `internal/repository/occurrence.go`   | occurrences table               | `ON CONFLICT (dedupe_key) DO NOTHING` (line 64)                   | WIRED    | Exact SQL clause present                               |
| `internal/repository/job.go`          | jobs table                      | `ON CONFLICT (idempotency_key, schedule_id) DO NOTHING` (line 43) | WIRED    | Exact SQL clause present                               |

---

### Requirements Coverage

| Requirement | Source Plan(s) | Description                                                                       | Status    | Evidence                                                                                      |
| ----------- | -------------- | --------------------------------------------------------------------------------- | --------- | --------------------------------------------------------------------------------------------- |
| SCHED-04    | 04-01, 04-03   | Schedule evaluation respects configured timezone including DST transitions         | SATISFIED | `computeCronOccurrences` with `IsInDSTGap`/`IsInFallBackOverlap`; 5 DST-specific test cases pass |
| SCHED-06    | 04-01, 04-03   | System applies configurable misfire policies (skip, fire_now, catch_up, next_only, clamp) with grace windows | SATISFIED | `ApplyMisfirePolicy` in `misfire.go`; 8 policy tests pass; Materializer calls per-schedule   |
| EXEC-06     | 04-02, 04-03   | Every job carries a framework-generated idempotency key for exactly-once effects   | SATISFIED | `JobIdempotencyKey(def.ID, occ.ID)` in `keys.go`; `ON CONFLICT` in both occurrence and job inserts; `TestMaterializer_DuplicateOccurrence` passes |

All three phase requirement IDs are satisfied. No orphaned requirements found — all three (SCHED-04, SCHED-06, EXEC-06) are mapped in REQUIREMENTS.md to Phase 4 and marked complete.

---

### Anti-Patterns Found

No blockers or stubs detected. The `return nil` occurrences in artifact files are all legitimate:
- Early-return guards for invalid input (e.g., invalid timezone, missing cron expression)
- Error propagation paths (e.g., `return nil, fmt.Errorf(...)`)
- Boundary conditions (e.g., empty occurrence slice for already-fired one-time schedules)

No TODO/FIXME/placeholder comments found in any phase artifact.

| File | Pattern | Severity | Verdict |
| ---- | ------- | -------- | ------- |
| `occurrence.go` | `return nil` (9 occurrences) | — | All are legitimate guards/error paths, not stubs |
| `materializer.go` | `return nil` (7 occurrences) | — | All are legitimate early-returns and error paths |

---

### Human Verification Required

The automated test suite exercises all core behaviors via unit tests with mocks. The following items require a running environment to observe directly:

#### 1. End-to-End DST Wall-Clock Accuracy

**Test:** Configure a cron schedule `30 2 * * *` in `America/New_York` and observe it across a DST spring-forward (March 8, 2026). Confirm the occurrence fires at 3:00 AM EDT (the first valid instant after the gap) rather than being silently dropped.
**Expected:** One occurrence appears at the zone transition end, with `IsDSTAdjusted=true` in the occurrence record.
**Why human:** Requires a real database and clock-manipulation or waiting for the actual transition; automated tests use time-fixed stubs.

#### 2. Misfire Policy Under Real Node Downtime

**Test:** Pause the process for 5 minutes while schedules are due (simulating downtime), then restart. Observe that the `fire_now` policy fires missed occurrences and `skip` discards them.
**Expected:** Correct occurrence state values (`fired` vs `skipped_misfire`) in the `occurrences` table, with matching jobs in the `jobs` table only for fired occurrences.
**Why human:** Requires a live PostgreSQL instance and controlled downtime simulation.

#### 3. Duplicate Rejection at Database Level

**Test:** Insert the same occurrence twice (same `dedupe_key`) by issuing two materialization ticks before the DB round-trips complete (race window). Confirm exactly one row in `occurrences` and one job in `jobs`.
**Expected:** Second `INSERT ... ON CONFLICT DO NOTHING` silently returns 0 rows affected; no duplicate job.
**Why human:** Concurrency testing under real DB load is outside unit test scope.

#### 4. Shutdown Order Observed in Logs

**Test:** Send `SIGTERM` to a running node and observe the structured log output.
**Expected:** Log sequence: `http server stopped` → `materializer stopped` → `lease manager stopped` → `raft node stopped` → `pools closed, shutdown complete`.
**Why human:** Requires running binary; cannot verify log ordering programmatically.

---

## Verification Summary

**All four phase success criteria are verified.** The phase goal is achieved:

1. **DST correctness** — `IsInDSTGap` detects spring-forward gaps via `time.Date` normalization mismatch; `IsInFallBackOverlap` detects second-pass via `IsDST=false + ZoneBounds` proximity; `ComputeOccurrences` applies both for cron and interval schedules. 7 DST-specific tests pass.

2. **Misfire policies** — `ApplyMisfirePolicy` implements all five policies as pure functions with configurable grace window. The Materializer invokes the policy per occurrence and routes `ActionFire` to job creation, `ActionSkip` to occurrence-only insert. 8 policy unit tests + 2 materializer integration tests pass.

3. **Idempotency** — `DedupeKey("{schedule_id}:{unix_seconds}")` and `JobIdempotencyKey("job:{schedule_id}:{occurrence_id}")` generate deterministic keys. DB-level `ON CONFLICT DO NOTHING` on both `occurrences.dedupe_key` and `jobs(idempotency_key, schedule_id)` enforce uniqueness. Duplicate scenario tested in `TestMaterializer_DuplicateOccurrence`.

4. **Continuous loop** — `Materializer.Run` drives a `time.Ticker` loop; `processPartition` iterates all `OwnedPartitions()` per tick; `processSchedule` commits occurrence+job records in a single atomic transaction and calls `AdvanceCheckpointInTx` to advance `next_fire_time`. Materializer is wired into `main.go` with correct shutdown sequencing. All 9 materializer unit tests pass.

**Test results:** 35 tests across `internal/scheduler` package — all PASS. `go build ./...` clean. `go vet ./...` clean. All 8 commit hashes from summaries verified in git log.

---

_Verified: 2026-02-23T14:45:00Z_
_Verifier: Claude (gsd-verifier)_
