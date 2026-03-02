# Roadmap: Tick Engine

## Milestones

- ✅ **v1.0 MVP** -- Phases 1-5.1 (shipped 2026-02-24)
- ✅ **v1.1 Runtime Engine** -- Phases 6-13 (shipped 2026-02-27)
- 🚧 **v1.2 Tech Debt Cleanup** -- Phases 14-16 (in progress)

## Phases

<details>
<summary>✅ v1.0 MVP (Phases 1-5.1) -- SHIPPED 2026-02-24</summary>

- [x] Phase 1: Schema and Domain Foundation (3/3 plans) -- completed 2026-02-21
- [x] Phase 2: Partition Lease Infrastructure (4/4 plans) -- completed 2026-02-21
- [x] Phase 3: Schedule Management API (5/5 plans) -- completed 2026-02-22
- [x] Phase 3.1: Cross-Phase Integration Wiring (2/2 plans) -- completed 2026-02-23 (INSERTED)
- [x] Phase 3.2: v1.0 Integration Polish (1/1 plan) -- completed 2026-02-23 (INSERTED)
- [x] Phase 4: Occurrence Materialization (3/3 plans) -- completed 2026-02-23
- [x] Phase 5: Job Execution (5/5 plans) -- completed 2026-02-24
- [x] Phase 5.1: HandlerRef Persistence Fix (1/1 plan) -- completed 2026-02-24 (INSERTED)

**8 phases, 24 plans, 51 tasks, 23/23 requirements**
See: milestones/v1.0-ROADMAP.md for full details

</details>

<details>
<summary>✅ v1.1 Runtime Engine (Phases 6-13) -- SHIPPED 2026-02-27</summary>

- [x] Phase 6: Observability Foundation (3/3 plans) -- completed 2026-02-25
- [x] Phase 7: Two-Tier Time Wheel (3/3 plans) -- completed 2026-02-25
- [x] Phase 8: WebSocket Dispatch and Control Plane (3/3 plans) -- completed 2026-02-26
- [x] Phase 9: DAG Runtime Resolution (3/3 plans) -- completed 2026-02-26
- [x] Phase 9.1: Integration & Metrics Polish (3/3 plans) -- completed 2026-02-26 (INSERTED)
- [x] Phase 10: Backpressure (2/2 plans) -- completed 2026-02-26
- [x] Phase 11: History API (2/2 plans) -- completed 2026-02-26
- [x] Phase 12: Data Retention (2/2 plans) -- completed 2026-02-27
- [x] Phase 13: Backpressure & Metrics Wiring (2/2 plans) -- completed 2026-02-27 (INSERTED)

**9 phases, 23 plans, 26/26 requirements**
See: milestones/v1.1-ROADMAP.md for full details

</details>

### v1.2 Tech Debt Cleanup (In Progress)

**Milestone Goal:** Eliminate all known tech debt from v1.0 and v1.1 -- recovery correctness, concurrency safety, and dispatch unification.

- [x] **Phase 14: Recovery & Fencing Correctness** - Fix recovery retry policy, materializer fencing, and occurrences schema alignment (completed 2026-02-27)
- [x] **Phase 15: Concurrency & Shutdown Safety** - Eliminate ExecutorHub data race and ensure clean goroutine shutdown (completed 2026-02-28)
- [x] **Phase 16: Dispatch Unification** - Wire QueueDepth tracking for in-process path and unify dispatch abstraction (completed 2026-03-02)

## Phase Details

### Phase 14: Recovery & Fencing Correctness
**Goal**: Recovery and materialization paths use correct fencing and carry schedule-configured policies, with schema matching domain model
**Depends on**: Nothing (first phase of v1.2; all fixes target existing code)
**Requirements**: RECOV-01, RECOV-02, RECOV-03
**Success Criteria** (what must be TRUE):
  1. Recovery scanner dispatches a recovered job using the schedule's configured RetryConfig (not the default policy) -- verified by test asserting non-default retry values propagate through recovery
  2. Materializer inserts occurrences via FencedExec (WHERE fencing_token = $current) so a stale node's writes are rejected at the SQL level -- verified by test showing stale token insert returns 0 rows affected
  3. Occurrences table has a `version` column and the repository read/write path round-trips the domain model's Version field -- verified by migration presence and test asserting Version survives store round-trip
**Plans**: 2 plans

Plans:
- [ ] 14-01-PLAN.md — Recovery RetryConfig propagation (RECOV-01)
- [ ] 14-02-PLAN.md — Materializer SQL-level fencing + occurrences version column (RECOV-02, RECOV-03)

### Phase 15: Concurrency & Shutdown Safety
**Goal**: All goroutine access patterns are race-free and background goroutines join cleanly on shutdown
**Depends on**: Phase 14 (fencing fixes may touch shared paths; clean base before concurrency work)
**Requirements**: CONC-01, CONC-02
**Success Criteria** (what must be TRUE):
  1. All WebSocket tests pass under `go test -race` with zero data race reports -- verified by running full WS test suite with race detector
  2. ExecutorHub field access (connection map, metrics counters) uses proper synchronization -- verified by code inspection showing mutex or channel protection on all shared fields
  3. DAG sweep goroutine and reaper goroutine terminate and are joined via wg.Wait() before Shutdown() returns -- verified by test that calls Shutdown() and asserts no leaked goroutines
**Plans**: 2 plans

Plans:
- [ ] 15-01-PLAN.md -- ExecutorHub channel-based concurrency (CONC-01)
- [ ] 15-02-PLAN.md -- Shutdown join and goroutine lifecycle (CONC-02)

### Phase 16: Dispatch Unification
**Goal**: In-process and WebSocket dispatch share a single abstraction with consistent backpressure tracking
**Depends on**: Phase 15 (race fixes to ExecutorHub may change dispatch interface; unified abstraction builds on stable foundation)
**Requirements**: DISP-01, DISP-02
**Success Criteria** (what must be TRUE):
  1. In-process dispatcher calls QueueDepthTracker.Dec() when a job completes -- verified by test showing queue depth counter decrements after in-process job completion
  2. A single Dispatcher interface exists that both in-process and WebSocket dispatch paths implement -- verified by both paths satisfying the same Go interface
  3. Callers (time wheel, recovery scanner) dispatch through the unified interface without knowing which transport is used -- verified by dispatch call sites using the abstraction, not concrete types
**Plans**: 2 plans

Plans:
- [ ] 16-01-PLAN.md — JobDispatcher interface, QueueDepthTracker injection, WSDispatcher adapter (DISP-01, DISP-02)
- [ ] 16-02-PLAN.md — Caller migration (RecoveryScanner, Materializer, main.go wiring) (DISP-01, DISP-02)

## Progress

**Execution Order:**
Phases execute in numeric order: 14 -> 15 -> 16

| Phase | Milestone | Plans Complete | Status | Completed |
|-------|-----------|----------------|--------|-----------|
| 1. Schema and Domain Foundation | v1.0 | 3/3 | Complete | 2026-02-21 |
| 2. Partition Lease Infrastructure | v1.0 | 4/4 | Complete | 2026-02-21 |
| 3. Schedule Management API | v1.0 | 5/5 | Complete | 2026-02-22 |
| 3.1. Cross-Phase Integration Wiring | v1.0 | 2/2 | Complete | 2026-02-23 |
| 3.2. v1.0 Integration Polish | v1.0 | 1/1 | Complete | 2026-02-23 |
| 4. Occurrence Materialization | v1.0 | 3/3 | Complete | 2026-02-23 |
| 5. Job Execution | v1.0 | 5/5 | Complete | 2026-02-24 |
| 5.1. HandlerRef Persistence Fix | v1.0 | 1/1 | Complete | 2026-02-24 |
| 6. Observability Foundation | v1.1 | 3/3 | Complete | 2026-02-25 |
| 7. Two-Tier Time Wheel | v1.1 | 3/3 | Complete | 2026-02-25 |
| 8. WebSocket Dispatch and Control Plane | v1.1 | 3/3 | Complete | 2026-02-26 |
| 9. DAG Runtime Resolution | v1.1 | 3/3 | Complete | 2026-02-26 |
| 9.1. Integration & Metrics Polish | v1.1 | 3/3 | Complete | 2026-02-26 |
| 10. Backpressure | v1.1 | 2/2 | Complete | 2026-02-26 |
| 11. History API | v1.1 | 2/2 | Complete | 2026-02-26 |
| 12. Data Retention | v1.1 | 2/2 | Complete | 2026-02-27 |
| 13. Backpressure & Metrics Wiring | v1.1 | 2/2 | Complete | 2026-02-27 |
| 14. Recovery & Fencing Correctness | 3/3 | Complete    | 2026-02-27 | - |
| 15. Concurrency & Shutdown Safety | 2/2 | Complete    | 2026-03-02 | - |
| 16. Dispatch Unification | 2/2 | Complete    | 2026-03-02 | - |
