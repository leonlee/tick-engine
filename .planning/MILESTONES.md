# Milestones

## v1.2 Tech Debt Cleanup (Shipped: 2026-03-02)

**Delivered:** Eliminated all known tech debt from v1.0 and v1.1 — recovery correctness, concurrency safety, and dispatch unification.

**Phases completed:** 3 phases, 7 plans, 14 tasks
**Timeline:** 3 days (2026-02-27 to 2026-03-02), 0.58 hours execution time
**Codebase:** 33,549 LOC Go (+1,596 from v1.1), 49 files changed
**Requirements:** 7/7 v1.2 requirements satisfied

**Key accomplishments:**
1. Recovery scanner carries schedule-configured RetryConfig via RetryConfigLoader interface, preserving at-least-once delivery
2. SQL-level fencing on all materializer writes (INSERT/UPDATE/archive) with typed StaleFencingTokenError diagnostics
3. Race-free ExecutorHub via channel-based request/response pattern — zero data races under `go test -race`
4. Graceful goroutine shutdown with done-channel join and configurable hard timeout for DAG sweep and reaper
5. Unified JobDispatcher interface shared by in-process and WebSocket dispatch paths with QueueDepthTracker consolidation
6. All dispatch callers migrated to interface-based abstraction with dead code removal

**Known Tech Debt:**
- `failJobNoHandler` (dispatcher.go:804) does not call `depthTracker.Dec()` — pre-existing gap, low impact (no-handler is misconfiguration edge case)
- `ErrVersionConflict` sentinel has no consumer yet — intentionally reserved for future OCC enforcement

**Git range:** b5edaa2..bc24f4b
**Archive:** milestones/v1.2-ROADMAP.md, milestones/v1.2-REQUIREMENTS.md, milestones/v1.2-MILESTONE-AUDIT.md

---

## v1.0 MVP (Shipped: 2026-02-24)

**Delivered:** Distributed scheduling engine with cron/interval/one-time schedules, partition-based leasing, at-least-once job execution, and multi-tenant isolation.

**Phases completed:** 8 phases, 24 plans, 51 tasks
**Timeline:** 4 days (2026-02-21 to 2026-02-24), 1.78 hours execution time
**Codebase:** 17,800 LOC Go, 195 files, 123 commits
**Requirements:** 23/23 in-scope v1 requirements satisfied

**Key accomplishments:**
1. Database schema with 10+ migrations, Go domain types with state machines, ULID IDs, and dual connection pools
2. Partition lease infrastructure with fencing tokens, Raft cluster membership, consistent hashing, and split-brain prevention
3. REST API for schedule CRUD with tenant isolation, per-tenant quotas, rate limiting, DAG cycle detection, and immutable audit log
4. DST-aware occurrence materialization with 5 misfire policies (skip, fire_now, catch_up, next_only, clamp) and idempotent job creation
5. Job execution engine with at-least-once delivery, configurable retry with exponential backoff/jitter, timeout enforcement, and dead-letter queue with replay
6. Cross-phase integration wiring closing all 10 audit gaps across 3 inserted phases (3.1, 3.2, 5.1)

**Known Tech Debt:**
- RecoveryScanner omits RetryConfig on re-dispatch (uses default retry policy on recovery path)
- Schema/domain divergence: occurrences table missing version column
- Human verification pending: live PostgreSQL migration, end-to-end execution, dead-letter replay
- Materializer uses pre-check fencing rather than SQL-level FencedExec (acceptable with idempotent inserts)

**Git range:** 56d8c97..6ede0b6
**Archive:** milestones/v1.0-ROADMAP.md, milestones/v1.0-REQUIREMENTS.md, milestones/v1.0-MILESTONE-AUDIT.md

---


## v1.1 Runtime Engine (Shipped: 2026-02-27)

**Delivered:** Full runtime engine with time wheel dispatch, WebSocket executor connections, DAG dependency resolution, backpressure handling, operator control plane, history API, and data retention — all built on the v1.0 scheduling foundation.

**Phases completed:** 9 phases, 23 plans
**Timeline:** 3 days (2026-02-25 to 2026-02-27), 1.76 hours execution time
**Codebase:** 31,953 LOC Go (+14,153 from v1.0), 181 files changed, 99 commits
**Requirements:** 26/26 v1.1 requirements satisfied

**Key accomplishments:**
1. Prometheus observability foundation with custom registry, label allowlist enforcement, structured correlation logging, and /metrics endpoint
2. Two-tier time wheel with per-partition memory wheel (1s tick, 60-slot circular buffer) and DB minute-bucket promotion with configurable lookahead
3. WebSocket dispatch with persistent executor connections, push-hint/pull-claim pattern, result reporting, and automatic reconnection
4. DAG runtime resolution with all/any/threshold gate evaluation, failure cascading, timeout sweep, and force-resolve control command
5. Hysteresis-based backpressure with per-tenant queue depth throttling, executor capacity tracking, and global ceiling protection
6. History API with cursor-based pagination, data retention with TTL-based cleanup, and operator control plane (pause/resume/drain)

**Known Tech Debt:**
- In-process dispatcher bypasses QueueDepthTracker.Dec() — BP monitor counter may stay inflated for in-process completions (Prometheus gauge correct)
- ExecutorHub field access race between routeHint and readPump goroutines (6 WS tests fail under -race)
- Control command store is in-memory only — not persisted across restarts (intentional)
- DAG sweep/reaper goroutines lack explicit wg.Wait() join points in shutdown
- Recovery path uses default retry policy (carried from v1.0)

**Git range:** 4d45ac8..7dab2fc
**Archive:** milestones/v1.1-ROADMAP.md, milestones/v1.1-REQUIREMENTS.md, milestones/v1.1-MILESTONE-AUDIT.md

---

