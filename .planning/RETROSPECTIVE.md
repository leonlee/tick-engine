# Project Retrospective

*A living document updated after each milestone. Lessons feed forward into future planning.*

## Milestone: v1.0 — MVP

**Shipped:** 2026-02-24
**Phases:** 8 | **Plans:** 24

### What Was Built
- Database schema with 10+ migrations, Go domain types with state machines, ULID IDs
- Partition lease infrastructure with fencing tokens, Raft cluster, consistent hashing
- REST API for schedule CRUD with tenant isolation, quotas, rate limiting, DAG cycle detection
- Occurrence materialization with 5 misfire policies and idempotent job creation
- Job execution with at-least-once delivery, retry with backoff/jitter, dead-letter queue

### What Worked
- Correctness-first approach (DB-only dispatch) validated all 23 requirements
- Audit-driven gap closure: 3 inserted phases (3.1, 3.2, 5.1) closed all 10 integration gaps
- Interface-based testing with hand-written pgx queries gave direct control

### What Was Inefficient
- DispatchRequest wrapper was a workaround that needed Phase 5.1 to fix (HandlerRef persistence)
- Some integration gaps discovered late that could have been caught with earlier cross-phase reviews

### Patterns Established
- Convention-based FencedExec (caller writes WHERE fencing_token, helper checks RowsAffected)
- Interface-first repository design with pgx implementations
- Audit-driven development loop: build → audit → insert gap-closure phase → re-audit

### Key Lessons
1. Gap-closure phases are a feature, not a bug — they catch integration issues before shipping
2. DB-only dispatch is a valid starting point that proves correctness before optimization
3. Hand-written queries over codegen maintains control without sacrificing testability

### Cost Observations
- Model mix: ~70% opus, ~30% sonnet (research/planning)
- Total execution time: 1.78 hours across 24 plans
- Notable: 4min average plan duration demonstrates tight plan→execute→verify loop

---

## Milestone: v1.1 — Runtime Engine

**Shipped:** 2026-02-27
**Phases:** 9 | **Plans:** 23

### What Was Built
- Prometheus observability with custom registry, label allowlist, correlation logging
- Two-tier time wheel with per-partition memory wheel (1s tick) and DB minute-bucket promotion
- WebSocket dispatch with persistent connections, push-hint/pull-claim, operator control plane
- DAG runtime resolution with all/any/threshold gates and timeout sweep
- Hysteresis-based backpressure with per-tenant queue depth and executor capacity tracking
- History API with cursor pagination and data retention with TTL-based cleanup

### What Worked
- Observability-first approach (Phase 6 before all others) meant every subsequent phase had metrics and logging from day one
- TDD in core phases (7, 8, 9) caught design issues early (e.g., circular import resolution)
- Audit-driven gap closure continued to work — 2 inserted phases (9.1, 13) caught wiring issues

### What Was Inefficient
- Backpressure components were fully implemented in Phase 10 but not wired into main.go — required separate Phase 13 to instantiate
- Phase 9.1 (integration polish) could have been avoided if metrics were wired at call sites during initial implementation
- Progress table in ROADMAP.md had formatting drift (missing milestone column for phases 10-13)

### Patterns Established
- Context-based correlation logging via WithCorrelation + LogFromContext pattern
- Hub pattern (single goroutine + channels) for WebSocket connection management
- Nil-safe optional dependencies for backward-compatible feature addition (bpChecker, depthTracker)
- CI grep check for bare slog regressions on maintained file list
- AcquireNamed lease pattern for non-partition singleton coordination

### Key Lessons
1. Wire components into main.go in the same phase they're built — dead code is invisible to audits until integration testing
2. Observability-first pays compound dividends: every subsequent phase gets correlation logging and metrics automatically
3. Hysteresis with hold time is essential for backpressure — simple threshold-based on/off causes oscillation
4. Per-edge gate_mode (not per-DAG) gives fine-grained dependency control without complexity
5. Cursor-based pagination with (time, id) composite key is strictly better than OFFSET for hash-partitioned tables

### Cost Observations
- Model mix: ~70% opus, ~30% sonnet/haiku (research, planning)
- Total execution time: 1.76 hours across 23 plans
- Notable: Phase 11 (History API) and Phase 13 (BP Wiring) completed in 6min and 5min respectively — well-scoped phases execute fastest

---

## Milestone: v1.2 — Tech Debt Cleanup

**Shipped:** 2026-03-02
**Phases:** 3 | **Plans:** 7

### What Was Built
- Recovery scanner with schedule-configured RetryConfig via RetryConfigLoader interface
- SQL-level fencing on all materializer writes with typed StaleFencingTokenError diagnostics
- Race-free ExecutorHub using channel-based request/response pattern with goleak detection
- Graceful goroutine shutdown with done-channel join and configurable hard timeout
- Unified JobDispatcher interface shared by in-process and WebSocket dispatch paths
- Dead code removal (Materializer legacy dispatch, dispatcherAdapter) and QueueDepthTracker wiring

### What Worked
- Targeted 3-phase structure was right-sized for debt cleanup — each phase addressed a distinct concern (correctness, concurrency, abstraction)
- Verification-first approach caught gaps early: Phase 14 needed plan 03 for build fix and WARN log completeness
- All 7 plans executed with zero deviations from plan (except Phase 15 which had 3 auto-fixed bugs inherent to the conversion)
- Milestone audit confirmed 100% requirement coverage before archival

### What Was Inefficient
- Phase 14 needed an unplanned 3rd plan (14-03) to fix a build error from 14-01 (main.go wire-up) and consolidate stale fencing handlers — could have been included in original scope
- One-liner extraction from SUMMARY.md frontmatter returned null for all files — summary-extract tool didn't find the field

### Patterns Established
- hubRequest pattern: external methods send typed request with unbuffered response channel to hub goroutine
- Done-channel goroutine join: Run(ctx) stores ctx/cancel, defers close(done), Shutdown() cancels + waits with timeout
- Typed error wrapping: Unwrap() preserves sentinel errors.Is() compatibility while carrying diagnostic data
- Setter injection (SetDepthTracker) for backward-compatible field addition without constructor change

### Key Lessons
1. Tech debt cleanup milestones are fast when scope is precise — 7 plans in 0.58 hours vs 24 plans in 1.78 hours (v1.0)
2. Channel-based single-goroutine ownership is the right concurrency model for connection hubs — eliminates entire classes of races
3. Verification gap closure (Phase 14 plan 03) proves the audit-driven loop works even within a single phase
4. Dead code removal (Materializer dispatcher field) should happen during abstraction changes, not deferred

### Cost Observations
- Model mix: ~80% opus, ~20% sonnet (planning/research)
- Total execution time: 0.58 hours across 7 plans
- Notable: Fastest milestone yet — 5.0min average plan duration, tight scope kept each plan focused

---

## Cross-Milestone Trends

### Process Evolution

| Milestone | Phases | Plans | Key Change |
|-----------|--------|-------|------------|
| v1.0 | 8 | 24 | Established audit-driven gap closure loop |
| v1.1 | 9 | 23 | Observability-first approach, inserted phases for wiring gaps |
| v1.2 | 3 | 7 | Targeted debt cleanup, channel-based concurrency, unified dispatch |

### Cumulative Stats

| Milestone | LOC | Files | Requirements | Execution Time |
|-----------|-----|-------|-------------|----------------|
| v1.0 | 17,800 | 195 | 23/23 | 1.78 hours |
| v1.1 | 31,953 | 376 | 26/26 | 1.76 hours |
| v1.2 | 33,549 | 425 | 7/7 | 0.58 hours |

### Top Lessons (Verified Across Milestones)

1. **Audit-driven gap closure works** — all 3 milestones used verification to catch and close gaps before shipping
2. **Wire in the same phase you build** — deferred wiring creates invisible dead code that audits catch late
3. **Interface-first design enables incremental feature addition** — nil-safe optional dependencies, CompletionHook setters, and ResultHandler interfaces all enable clean phase boundaries
4. **Dedicated cleanup milestones are fast and effective** — precise scope (v1.2: 7 plans, 0.58h) vs feature milestones (v1.0: 24 plans, 1.78h)
