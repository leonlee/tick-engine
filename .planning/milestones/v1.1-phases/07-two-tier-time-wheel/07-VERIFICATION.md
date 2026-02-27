---
phase: 07-two-tier-time-wheel
verified: 2026-02-25T17:55:00Z
status: passed
score: 12/12 must-haves verified
re_verification: false
gaps: []
human_verification: []
---

# Phase 7: Two-Tier Time Wheel Verification Report

**Phase Goal:** The scheduler dispatches due jobs from a per-partition memory wheel instead of polling the DB every tick, while DB minute-buckets remain the authoritative source of truth
**Verified:** 2026-02-25T17:55:00Z
**Status:** passed
**Re-verification:** No — initial verification

## Goal Achievement

### Observable Truths

| #  | Truth                                                                                                   | Status     | Evidence                                                                                                     |
|----|---------------------------------------------------------------------------------------------------------|------------|--------------------------------------------------------------------------------------------------------------|
| 1  | TimeWheel is a 60-slot circular buffer where Add places entries by second and Tick drains the current slot | VERIFIED | `wheel.go`: `const SlotCount = 60`, `Add()` uses `entry.ScheduledAt.Second()` as slot index, `Tick()` drains and advances with wrap-around. All 9 tests pass. |
| 2  | DispatchQueue wraps a buffered Go channel with non-blocking Push and context-aware Drain                 | VERIFIED | `dispatchqueue.go`: `Push()` uses `select/default` (non-blocking), `Chan()` returns read-only channel. All 5 tests pass. |
| 3  | WheelConfig section in config with 4 fields and defaults                                                | VERIFIED | `config.go`: `WheelConfig` struct with 4 fields, defaults applied in `applyDefaults()`, validation in `Validate()`, "wheel" prefix in `envCallback`. |
| 4  | 4 new Prometheus metrics registered: te_tick_drift_seconds, te_wheel_size, te_promotion_latency_seconds, te_dispatch_recheck_skipped_total | VERIFIED | `metrics.go`: all 4 vars declared and registered in `RegisterMetrics()`. Allowlist tests pass for all 11 metrics. |
| 5  | Job state 'skipped' exists as a valid terminal state with queued->skipped transition                     | VERIFIED | `domain/job.go`: `JobStateSkipped State = "skipped"` constant, `JobStateQueued` transitions include `JobStateSkipped`, no outgoing transitions from skipped. |
| 6  | Promoter queries DB for queued jobs within the lookahead window and returns PromotionEntry slices       | VERIFIED | `promoter.go`: `Promote()` calls `store.QueryUpcomingJobs(ctx, partitionID, now, to, 1000)`, returns `[]*repository.PromotionEntry`. All promoter tests pass. |
| 7  | PromotionRepository.QueryUpcomingJobs uses the existing idx_jobs_partition_queued partial index         | VERIFIED | `repository/promotion.go`: SQL query filters `WHERE j.partition_id = $1 AND j.state = 'queued' AND j.scheduled_time >= $2 AND j.scheduled_time < $3`. Index targeted by matching WHERE clause. |
| 8  | Promoter runs on two triggers: event-driven notification channel and periodic fallback poll              | VERIFIED | `promoter.go`: `Run()` loop `select`s on `ctx.Done`, `p.notifyCh`, and `ticker.C`. Non-blocking `Notify()` uses buffered channel. Tests for initial, notify, and poll paths all pass. |
| 9  | ScheduleStateChecker performs per-job PK lookup on schedule_states before dispatch                       | VERIFIED | `statecheck.go` defines interface; `repository/promotion.go` implements `IsScheduleActive()` via `SELECT state FROM schedule_states WHERE schedule_id = $1` (single PK lookup). `wheelmanager.go` calls it in `dispatchEntry()`. |
| 10 | Each partition has its own wheel, promoter, and tick goroutine managed by WheelManager                  | VERIFIED | `wheelmanager.go`: `OnPartitionAcquired()` creates `NewTimeWheel`, `NewPromoter`, starts `runTick` and `promoter.Run` goroutines per partition. State tracked in `wheels map[int]*wheelState`. All 10 WheelManager tests pass. |
| 11 | Materializer notifies promoter after committing new jobs instead of dispatching directly                 | VERIFIED | `materializer.go`: post-commit block uses `if m.notifier != nil { m.notifier.NotifyPromotion(...) } else if m.dispatcher != nil { ... }`. `main.go` passes `wheelMgr` as notifier. |
| 12 | main.go creates WheelManager, DispatchQueue, and wires correct shutdown order                           | VERIFIED | `main.go`: creates `dispatchQueue` and `wheelMgr`, calls `manager.SetPartitionChangeListener(wheelMgr)`, drain goroutine reads from `dispatchQueue.Chan()`. Shutdown order: HTTP -> Ops -> Materializer -> WheelManager -> Dispatcher -> Recovery -> Lease -> Raft -> Pools. |

**Score:** 12/12 truths verified

---

### Required Artifacts

| Artifact                              | Expected                                          | Status   | Details                                                             |
|---------------------------------------|---------------------------------------------------|----------|---------------------------------------------------------------------|
| `internal/scheduler/wheel.go`         | TimeWheel 60-slot circular buffer                 | VERIFIED | 113 lines. Exports `TimeWheel`, `NewTimeWheel`, `WheelEntry`, `SlotCount`. Full Add/Tick/Clear/Size/Rebuild. |
| `internal/scheduler/dispatchqueue.go` | DispatchQueue with non-blocking Push              | VERIFIED | 59 lines. Exports `DispatchQueue`, `NewDispatchQueue`, `DispatchItem`. Push/Chan/Len/Close all implemented. |
| `internal/scheduler/promoter.go`      | Promoter with event-driven + poll fallback        | VERIFIED | 129 lines. Exports `Promoter`, `PromoterConfig`, `PromotionStore`. Dual-trigger Run loop with Notify. |
| `internal/scheduler/statecheck.go`    | ScheduleStateChecker and JobSkipper interfaces    | VERIFIED | 23 lines. Both interfaces defined with correct signatures. Implemented by PromotionRepository. |
| `internal/scheduler/wheelmanager.go`  | WheelManager with per-partition lifecycle         | VERIFIED | 360 lines. Exports `WheelManager`, `WheelManagerConfig`. OnPartitionAcquired/OnPartitionLost/runTick/dispatchEntry all implemented. |
| `internal/repository/promotion.go`    | PromotionRepository with 3 DB methods             | VERIFIED | 164 lines. Exports `PromotionRepository`, `NewPromotionRepository`, `PromotionEntry`. All 3 methods: QueryUpcomingJobs, IsScheduleActive, SkipJob. |
| `internal/config/config.go`           | WheelConfig section with 4 fields, defaults, validation | VERIFIED | `WheelConfig` struct with 4 koanf-tagged fields. Defaults in `applyDefaults()`. Validation in `Validate()`. "wheel" prefix in envCallback. |
| `internal/observability/metrics.go`   | 4 wheel-specific Prometheus metrics registered    | VERIFIED | `TickDrift`, `WheelSize`, `PromotionLatency`, `DispatchRecheckSkipped` declared and registered in `RegisterMetrics()`. |
| `internal/domain/job.go`              | JobStateSkipped constant and queued->skipped transition | VERIFIED | `JobStateSkipped State = "skipped"`. Added to `JobStateQueued` transitions. Terminal (no outgoing). |
| `internal/partition/manager.go`       | PartitionChangeListener interface and callbacks   | VERIFIED | Interface defined at lines 59-62. `SetPartitionChangeListener` method at line 87. Callbacks in `acquireTargetPartitions`, `renewCycle`, and `Stop`. |
| `internal/scheduler/materializer.go`  | PromoterNotifier interface and conditional dispatch | VERIFIED | `PromoterNotifier` interface at lines 59-61. `notifier` field on Materializer. Conditional post-commit path at lines 328-337. |
| `cmd/tick-engine/main.go`             | Full integration wiring for wheel system          | VERIFIED | `NewWheelManager` called at line 180. `SetPartitionChangeListener` at line 189. Drain goroutine at lines 193-201. WheelManager stop in shutdown sequence. |
| `internal/storage/migrations/20260225100001_add_job_skipped_state.sql` | Documentation migration for skipped state | VERIFIED | File exists. Correct goose up/down. Documents skipped state; no schema change needed (TEXT column with app FSM). |

---

### Key Link Verification

| From                                    | To                                      | Via                                          | Status   | Evidence                                                    |
|-----------------------------------------|-----------------------------------------|----------------------------------------------|----------|-------------------------------------------------------------|
| `internal/scheduler/wheel.go`           | `internal/domain/job.go`                | WheelEntry references domain.Job             | VERIFIED | `WheelEntry.Job *domain.Job` at line 17. Import at line 9. |
| `internal/observability/metrics.go`     | Used by wheelmanager                    | TickDrift, WheelSize, DispatchRecheckSkipped | VERIFIED | `observability.TickDrift`, `WheelSize`, `DispatchRecheckSkipped` all called in `wheelmanager.go`. |
| `internal/scheduler/promoter.go`        | `internal/repository/promotion.go`      | PromotionStore interface                     | VERIFIED | `PromotionStore` interface in promoter.go; `PromotionRepository` implements it in repository. |
| `internal/scheduler/statecheck.go`      | `internal/repository/promotion.go`      | ScheduleStateChecker interface               | VERIFIED | `ScheduleStateChecker` interface in statecheck.go; `IsScheduleActive` implemented by PromotionRepository. |
| `internal/repository/promotion.go`      | `internal/storage/migrations`           | Uses idx_jobs_partition_queued index         | VERIFIED | SQL in `QueryUpcomingJobs` targets the partial index via `WHERE state='queued' AND partition_id=$1`. |
| `internal/scheduler/wheelmanager.go`    | `internal/scheduler/wheel.go`           | WheelManager creates TimeWheel per partition | VERIFIED | `NewTimeWheel(time.Now().UTC())` at line 94 in `OnPartitionAcquired`. |
| `internal/scheduler/wheelmanager.go`    | `internal/scheduler/promoter.go`        | WheelManager creates Promoter per partition  | VERIFIED | `NewPromoter(...)` at line 97 in `OnPartitionAcquired`. `promoter.Promote()` called in `runTick`. |
| `internal/scheduler/wheelmanager.go`    | `internal/scheduler/statecheck.go`      | WheelManager uses ScheduleStateChecker       | VERIFIED | `wm.stateChecker.IsScheduleActive(ctx, scheduleID)` at line 250 in `dispatchEntry`. |
| `internal/scheduler/wheelmanager.go`    | `internal/scheduler/dispatchqueue.go`   | WheelManager pushes to DispatchQueue         | VERIFIED | `wm.dispatchQueue.Push(&DispatchItem{...})` at line 281 in `dispatchEntry`. |
| `internal/scheduler/materializer.go`    | `internal/scheduler/promoter.go`        | Materializer notifies promoter via interface | VERIFIED | `m.notifier.NotifyPromotion([]int{def.PartitionID})` at line 331 in `processSchedule`. |
| `internal/partition/manager.go`         | `internal/scheduler/wheelmanager.go`    | Manager calls PartitionChangeListener        | VERIFIED | `m.listener.OnPartitionAcquired(ctx, pid)` in `acquireTargetPartitions`. `m.listener.OnPartitionLost(pid)` in `renewCycle` and `Stop`. |
| `cmd/tick-engine/main.go`               | `internal/scheduler/wheelmanager.go`    | main.go creates and wires WheelManager       | VERIFIED | `NewWheelManager` at line 180, `SetPartitionChangeListener(wheelMgr)` at line 189. |

---

### Requirements Coverage

| Requirement | Plans  | Description                                                                                                  | Status    | Evidence                                                                          |
|-------------|--------|--------------------------------------------------------------------------------------------------------------|-----------|-----------------------------------------------------------------------------------|
| TWHL-01     | 01, 03 | Per-partition memory wheel with 1-second tick and 60-slot circular buffer dispatches due jobs each tick      | SATISFIED | `TimeWheel` (60-slot, `SlotCount=60`). `runTick` in wheelmanager fires every `1*time.Second`. WheelManager creates per-partition wheels. |
| TWHL-02     | 01, 02 | DB minute-buckets serve as source of truth with indexed column for efficient promotion queries               | SATISFIED | `QueryUpcomingJobs` uses `idx_jobs_partition_queued` partial index. DB is the authoritative source; wheel is populated from DB and cleared on partition loss. |
| TWHL-03     | 02, 03 | Configurable promotion window per node loads upcoming DB minute-buckets into memory wheel (default 2 minutes) | SATISFIED | `WheelConfig.PromotionWindow` defaults to 2 minutes. Used in `Promoter.Promote()` as `LookaheadWindow`. `Promoter.Run()` polls at `PromotionPollInterval`. |
| TWHL-04     | 03     | On partition rebalance, new owner rebuilds memory wheel from DB and reconciles in-flight jobs with misfire policies | SATISFIED | `OnPartitionAcquired` waits `RebalanceGracePeriod`, calls `QueryUpcomingJobs` to rebuild wheel, calls `recoveryScanner.ScanPartitions`. `OnPartitionLost` cancels goroutines and clears wheel. |

All 4 phase requirements confirmed mapped to Phase 7 in REQUIREMENTS.md traceability table. No orphaned requirements detected.

---

### Anti-Patterns Found

| File                                 | Pattern                                       | Severity    | Impact                                                                                              |
|--------------------------------------|-----------------------------------------------|-------------|-----------------------------------------------------------------------------------------------------|
| `internal/observability/metrics.go` + `internal/scheduler/promoter.go` | `PromotionLatency` metric registered but `Observe()` never called | Warning | The `te_promotion_latency_seconds` histogram will always be empty at runtime. The plan (Plan 02 Task 2) and Plan 01 success criteria both stated "4 new Prometheus metrics" — the metric is registered but produces no telemetry. Not a blocker for dispatch correctness. |

No placeholder comments, empty implementations, or return-null stubs found in any phase artifacts.

---

### Human Verification Required

None. All observable truths are fully verifiable via code inspection and test execution.

---

### Test Suite Results

All tests pass:

- `go test ./internal/scheduler/ -run "TestWheel|TestDispatchQueue"` — PASS (9 wheel + 5 dispatch queue tests)
- `go test ./internal/scheduler/ -run "TestPromoter|TestStateCheck"` — PASS (7 promoter + 6 statecheck tests)
- `go test ./internal/scheduler/ -run "TestWheelManager"` — PASS (10 WheelManager tests)
- `go test ./internal/config/` — PASS (WheelConfig defaults and env override)
- `go test ./internal/domain/` — PASS (queued->skipped transition, skipped as terminal)
- `go test ./internal/observability/` — PASS (all 11 metrics pass allowlist, 4 wheel metrics included)
- `go test ./internal/partition/` — PASS (PartitionChangeListener callbacks wired)
- `go test ./... -count=1 -short` — PASS (all packages)
- `go build ./cmd/tick-engine/` — PASS (binary builds)
- `go vet ./...` — PASS (no vet errors)

---

### Gaps Summary

No gaps blocking goal achievement. The phase goal is fully realized: the scheduler dispatches due jobs from a per-partition memory wheel (60-slot circular buffer with 1-second tick) and DB remains the authoritative source of truth (QueryUpcomingJobs populates the wheel; wheel is cleared on partition loss; recovery scanner reconciles on rebalance).

One warning-level observation: `te_promotion_latency_seconds` (PromotionLatency) is registered but its `.Observe()` is never called. This means the histogram produces no data at runtime. This does not affect correctness or dispatch behavior, but the metric provides no operational visibility into promotion query latency. It can be instrumented in a follow-up without requiring a phase gap closure.

---

_Verified: 2026-02-25T17:55:00Z_
_Verifier: Claude (gsd-verifier)_
