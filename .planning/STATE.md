---
gsd_state_version: 1.0
milestone: v1.2
milestone_name: Tech Debt Cleanup
status: executing
last_updated: "2026-03-02T04:59:40Z"
progress:
  total_phases: 3
  completed_phases: 2
  total_plans: 7
  completed_plans: 6
---

# Project State

## Project Reference

See: .planning/PROJECT.md (updated 2026-02-27)

**Core value:** Tasks fire reliably at the right time with at-least-once delivery, even under node failures and partition rebalancing
**Current focus:** v1.2 Tech Debt Cleanup -- Phase 16 (Dispatch Unification)

## Current Position

Phase: 16 of 16 (Dispatch Unification)
Plan: 1 of 2 in current phase (16-01 complete)
Status: Executing Phase 16
Last activity: 2026-03-02 -- Completed 16-01 (Interface & Tracker)

Progress: [████████░░] 86%

## Performance Metrics

**v1.0 Velocity:**
- Total plans completed: 24
- Average duration: 4min
- Total execution time: 1.78 hours

**v1.1 Velocity:**
- Total plans completed: 23
- Average duration: 4.9min
- Total execution time: 1.76 hours

**v1.2 Velocity:**
- Total plans completed: 6
- Average duration: 5.0min
- Total execution time: 0.50 hours

| Phase | Plan | Duration | Tasks | Files |
|-------|------|----------|-------|-------|
| 14 | 01 | 3min | 2 | 3 |
| 14 | 02 | 6min | 2 | 6 |
| 14 | 03 | 3min | 2 | 5 |
| 15 | 01 | 9min | 2 | 5 |
| 15 | 02 | 5min | 2 | 5 |
| 16 | 01 | 4min | 2 | 4 |

## Accumulated Context

### Decisions

Decisions are logged in PROJECT.md Key Decisions table.
v1.0 decisions archived -- see milestones/v1.0-ROADMAP.md for full history.
v1.1 decisions archived -- see milestones/v1.1-ROADMAP.md for full history.

- (14-01) RetryConfigLoader uses (json.RawMessage, bool, error) triple for found/not-found/error distinction
- (14-01) Recovery fallback to nil RetryConfig (system default) on both missing schedule and loader error preserves at-least-once
- (14-02) Two-step fencing (SELECT EXISTS + INSERT) for occurrence inserts; JOIN-based fencing for UPDATEs
- (14-02) Stale fencing token handled gracefully at every write site: WARN + metric + OnStaleToken + skip
- (14-03) ScheduleRetryConfigLoader as standalone struct to keep ScheduleRepository interface lean
- (14-03) StaleFencingTokenError uses Unwrap() for errors.Is compatibility while carrying current DB token
- (14-03) handleStaleFencingToken helper consolidates 5 WARN sites with context parameter
- (15-01) Use h.done channel (not h.ctx) for shutdown signaling in external methods to avoid race on ctx field
- (15-01) processMessage Register case calls handleRegister directly since it runs inside hub goroutine already
- (15-01) TestNonBlockingSendOnFullChannel converted to unit-test style to avoid writePump timing dependency
- (15-02) ShutdownTimeoutError defined per-package (dag, retention) to keep packages independent
- (15-02) Shutdown uses sync.Once for idempotent cancel; Run() stores ctx/cancel internally
- (16-01) JobDispatcher interface returns error (not void) enabling callers to react to dispatch failures
- (16-01) SetDepthTracker setter pattern preserves backward compatibility -- NewDispatcher signature unchanged
- (16-01) HintDispatcher narrow interface imports wsconn.HintMessage directly (no type duplication, no circular imports)
- (16-01) Nil depthTracker falls back to direct Prometheus gauge for backward compatibility

### Pending Todos

None.

### Blockers/Concerns

- ~~Recovery path uses default retry policy instead of schedule-configured (tech debt from v1.0) -- Phase 14~~ RESOLVED in 14-01
- ~~Materializer uses pre-check fencing rather than SQL-level FencedExec (tech debt from v1.0) -- Phase 14~~ RESOLVED in 14-02
- ~~ExecutorHub field access race (6 WS tests fail under -race) -- Phase 15~~ RESOLVED in 15-01
- ~~DAG sweep/reaper goroutines lack wg.Wait() join on shutdown -- Phase 15~~ RESOLVED in 15-02
- ~~In-process dispatcher bypasses QueueDepthTracker.Dec() -- Phase 16~~ RESOLVED in 16-01 (tracker injected via SetDepthTracker, wiring in 16-02)

### Quick Tasks Completed

| # | Description | Date | Commit | Directory |
|---|-------------|------|--------|-----------|
| 1 | generate git ignore file and MIT license and readme | 2026-02-24 | ceb4988 | [1-generate-git-ignore-file-and-mit-license](./quick/1-generate-git-ignore-file-and-mit-license/) |

## Session Continuity

Last session: 2026-03-02
Stopped at: Completed 16-01-PLAN.md (Interface & Tracker)
Next step: Execute 16-02-PLAN.md (Caller migration)
