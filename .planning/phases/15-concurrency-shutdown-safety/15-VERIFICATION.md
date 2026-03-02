---
phase: 15-concurrency-shutdown-safety
verified: 2026-03-02T00:00:00Z
status: passed
score: 8/8 must-haves verified
re_verification:
  previous_status: gaps_found
  previous_score: 6/8
  gaps_closed:
    - "DAG sweep goroutine terminates and is joined via done channel before Shutdown returns"
    - "Reaper goroutine terminates and is joined via done channel before Shutdown returns"
  gaps_remaining: []
  regressions: []
---

# Phase 15: Concurrency & Shutdown Safety Verification Report

**Phase Goal:** All goroutine access patterns are race-free and background goroutines join cleanly on shutdown
**Verified:** 2026-03-02T00:00:00Z
**Status:** passed
**Re-verification:** Yes — after gap closure (previous score 6/8, previous status gaps_found)

## Goal Achievement

### Observable Truths

| # | Truth | Status | Evidence |
|---|-------|--------|----------|
| 1 | All ExecutorHub external methods route through hub goroutine via channel-based request/response | VERIFIED | hub.go: hubRequest type, requests channel, handleRequest dispatcher all present and substantive; unchanged from initial verification |
| 2 | All WS tests pass under go test -race with zero data race reports | VERIFIED | `go test -race -count=1 ./internal/wsconn/` -> `ok ... 5.791s`; zero DATA RACE lines |
| 3 | Hub request/response uses unbuffered channels for strict synchronization | VERIFIED | hub.go: `requests: make(chan hubRequest)` — unbuffered; unchanged |
| 4 | processMessage is called from readPump goroutine but routes through hub channels | VERIFIED | executor_conn.go: readPump sends reqProcessMessage via hub.requests, waits on doneCh; unchanged |
| 5 | DAG sweep goroutine terminates and is joined via done channel before Shutdown returns | VERIFIED | sweep.go: `stop` channel (closed by Shutdown) + `done` channel (closed by Run); no cancel/ctx struct fields; `go test -race ./internal/dag/` -> `ok 2.058s`; TestDepTimeoutSweep_ShutdownJoins passes |
| 6 | Reaper goroutine terminates and is joined via done channel before Shutdown returns | VERIFIED | reaper.go: `stop` channel (closed by Shutdown) + `done` channel (closed by Run); no cancel/ctx struct fields; `go test -race ./internal/retention/` -> `ok 1.753s`; TestReaper_ShutdownJoins passes |
| 7 | Shutdown returns ShutdownTimeoutError if goroutines don't join within configurable hard timeout | VERIFIED | Both sweep.go and reaper.go have ShutdownTimeoutError type and `time.After(shutdownTimeout)` select in Shutdown(); TestDepTimeoutSweep_ShutdownTimeout and TestReaper_ShutdownTimeout pass |
| 8 | Background goroutines finish their current iteration before exiting (graceful, not abrupt) | VERIFIED | Both Run() methods use `select { case <-ctx.Done(): / case <-s.stop: / case <-ticker.C: }` — cancellation fires only at the next select iteration, after current sweep/purge completes |

**Score:** 8/8 truths verified

### Required Artifacts

| Artifact | Expected | Status | Details |
|----------|----------|--------|---------|
| `internal/wsconn/hub.go` | Channel-based hub with hubRequest types and response channels | VERIFIED | Unchanged from initial verification; hubRequest struct, requests channel, handleRequest dispatcher all present |
| `internal/wsconn/hub_test.go` | Race-free tests plus goleak integration | VERIFIED | Unchanged; goleak.VerifyTestMain present, 20+ tests, all pass under -race |
| `internal/wsconn/hub_stress_test.go` | //go:build stress tests | VERIFIED | Unchanged; //go:build stress tag, 3 concurrent stress tests |
| `internal/dag/sweep.go` | DepTimeoutSweep with stop/done channels and Shutdown method | VERIFIED | Root cause fixed: stop channel (chan struct{}) replaces cancel func field; no s.cancel or s.ctx struct fields; Shutdown calls `close(s.stop)` via once.Do, waits on `s.done`; zero data races under -race |
| `internal/retention/reaper.go` | Reaper with stop/done channels and Shutdown method | VERIFIED | Root cause fixed: stop channel (chan struct{}) replaces cancel func field; no r.cancel or r.ctx struct fields; Shutdown calls `close(r.stop)` via once.Do, waits on `r.done`; zero data races under -race |
| `cmd/tick-engine/main.go` | Ordered shutdown calling Shutdown() instead of bare cancelFunc() | VERIFIED | Lines 545-554: `depSweep.Shutdown()` with error logging, `reaper.Shutdown()` with error logging; no bare cancelSweep()/cancelReaper() present; ShutdownTimeout: 30*time.Second in ReaperConfig |

### Key Link Verification

| From | To | Via | Status | Details |
|------|----|-----|--------|---------|
| hub.go DispatchHint | hub Run goroutine | h.requests <- hubRequest | WIRED | Unchanged from initial verification |
| hub.go DispatchCommand | hub Run goroutine | h.requests <- hubRequest | WIRED | Unchanged from initial verification |
| internal/control/service.go | internal/wsconn/hub.go | CommandHub interface | WIRED | Unchanged from initial verification |
| main.go shutdown sequence | internal/dag/sweep.go Shutdown | depSweep.Shutdown() | WIRED | main.go:545 `if err := depSweep.Shutdown(); err != nil` |
| main.go shutdown sequence | internal/retention/reaper.go Shutdown | reaper.Shutdown() | WIRED | main.go:551 `if err := reaper.Shutdown(); err != nil` |
| sweep.go Shutdown | sweep.go Run goroutine | close(s.stop) -> case <-s.stop | WIRED | Shutdown closes stop channel via sync.Once; Run selects on s.stop; no cancel field accessed cross-goroutine |
| reaper.go Shutdown | reaper.go Run goroutine | close(r.stop) -> case <-r.stop | WIRED | Shutdown closes stop channel via sync.Once; Run selects on r.stop; no cancel field accessed cross-goroutine |

### Requirements Coverage

| Requirement | Source Plan | Description | Status | Evidence |
|-------------|-------------|-------------|--------|----------|
| CONC-01 | 15-01-PLAN.md | ExecutorHub field access is race-free — all WS tests pass under go test -race | SATISFIED | `go test -race ./internal/wsconn/` -> ok 5.791s; zero DATA RACE reports; channel-based hub pattern is substantive and wired |
| CONC-02 | 15-02-PLAN.md | DAG sweep and reaper goroutines join cleanly on shutdown via done-channel join | SATISFIED | `go test -race ./internal/dag/` -> ok 2.058s; `go test -race ./internal/retention/` -> ok 1.753s; both packages zero DATA RACE reports; Shutdown/done-channel join pattern implemented and tested with ShutdownJoins, ShutdownTimeout, ShutdownIdempotent tests |

No orphaned requirements: REQUIREMENTS.md maps CONC-01 and CONC-02 to Phase 15 only; both are accounted for by plan declarations.

### Anti-Patterns Found

None. The previous blockers (data race on cancel/ctx struct fields written by Run goroutine and read by Shutdown goroutine) are eliminated. Both sweep.go and reaper.go no longer store a cancel func or ctx as a struct field accessed across goroutine boundaries. The synchronization mechanism is now a `stop chan struct{}` that is closed once by Shutdown and selected on by Run — a standard Go channel-close broadcast pattern with no shared mutable state.

### Human Verification Required

None. All checks are automated (build, race detector, test execution).

### Gap Closure Summary

**Both gaps from the initial verification are closed.**

**Gap 1 — DAG sweep data race (sweep.go):**
The previous implementation called `context.WithCancel(ctx)` inside `Run()` and stored the result in `s.ctx` and `s.cancel` struct fields. `Shutdown()` then called `s.cancel()` from a different goroutine, creating a data race on the struct fields.

The fix replaced the cancel-func pattern entirely with a `stop chan struct{}` field. `Shutdown()` closes `s.stop` via `sync.Once`; `Run()` selects on `s.stop` and exits. No struct field is written by one goroutine and read by another. `go test -race ./internal/dag/` now passes cleanly.

**Gap 2 — Reaper data race (reaper.go):**
Identical root cause and identical fix. `r.cancel`/`r.ctx` fields are gone. `stop chan struct{}` pattern is used. `go test -race ./internal/retention/` now passes cleanly.

**Regression check on previously-passing items:**
- `go test -race ./internal/wsconn/` still passes (5.791s, zero races)
- `go build ./...` succeeds with no errors
- All 8 truths verified; no regressions detected

---

_Verified: 2026-03-02T00:00:00Z_
_Verifier: Claude (gsd-verifier)_
