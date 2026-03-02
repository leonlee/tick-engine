# Requirements: Tick Engine

**Defined:** 2026-02-27
**Core Value:** Tasks fire reliably at the right time with at-least-once delivery, even under node failures and partition rebalancing — correctness over latency.

## v1.2 Requirements

Requirements for tech debt cleanup. Each maps to roadmap phases.

### Recovery & Fencing

- [x] **RECOV-01**: Recovery scanner dispatches jobs with schedule-configured RetryConfig instead of default policy
- [x] **RECOV-02**: Materializer uses SQL-level FencedExec (WHERE fencing_token) instead of pre-check fencing
- [x] **RECOV-03**: Occurrences table includes version column matching domain model

### Concurrency & Shutdown

- [x] **CONC-01**: ExecutorHub field access is race-free — all WS tests pass under `go test -race`
- [x] **CONC-02**: DAG sweep and reaper goroutines join cleanly on shutdown via wg.Wait()

### Backpressure & Dispatch

- [x] **DISP-01**: In-process dispatcher calls QueueDepthTracker.Dec() on job completion
- [x] **DISP-02**: In-process and WebSocket dispatch paths share a unified Dispatcher abstraction

## Future Requirements

None — this is a cleanup milestone.

## Out of Scope

| Feature | Reason |
|---------|--------|
| New scheduling features | This milestone is strictly tech debt cleanup |
| Performance optimization | Correctness fixes only, not perf tuning |
| Additional observability | Metrics/logging already shipped in v1.1 |
| Control command persistence | Intentionally in-memory (noted in v1.1, not debt) |

## Traceability

Which phases cover which requirements. Updated during roadmap creation.

| Requirement | Phase | Status |
|-------------|-------|--------|
| RECOV-01 | Phase 14 | Complete |
| RECOV-02 | Phase 14 | Complete |
| RECOV-03 | Phase 14 | Complete |
| CONC-01 | Phase 15 | Complete |
| CONC-02 | Phase 15 | Complete |
| DISP-01 | Phase 16 | Complete |
| DISP-02 | Phase 16 | Complete |

**Coverage:**
- v1.2 requirements: 7 total
- Mapped to phases: 7
- Unmapped: 0

---
*Requirements defined: 2026-02-27*
*Last updated: 2026-02-27 after roadmap creation*
