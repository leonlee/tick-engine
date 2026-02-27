---
gsd_state_version: 1.0
milestone: v1.0
milestone_name: Runtime Engine
status: unknown
last_updated: "2026-02-27T03:07:58.877Z"
progress:
  total_phases: 8
  completed_phases: 8
  total_plans: 21
  completed_plans: 21
---

# Project State

## Project Reference

See: .planning/PROJECT.md (updated 2026-02-24)

**Core value:** Tasks fire reliably at the right time with at-least-once delivery, even under node failures and partition rebalancing
**Current focus:** Phase 13 - Backpressure & Metrics Wiring

## Current Position

Phase: 13 (Backpressure & Metrics Wiring) -- Plan 2/2 Complete
Plan: 2 of 2
Status: Phase 13 Complete
Last activity: 2026-02-27 -- Completed 13-02-PLAN.md (Production BP wiring, env overrides, QueueDepth bug fix)

Progress: v1.0 [##########] 100% | v1.1 [##########] 100% | Gap closure [######----] 60%

## Performance Metrics

**v1.0 Velocity:**
- Total plans completed: 24
- Average duration: 4min
- Total execution time: 1.78 hours

**v1.1 Velocity:**
- Total plans completed: 21
- Average duration: 4.9min
- Total execution time: 1.76 hours

**By Phase (v1.1):**

| Phase | Plans | Total | Avg/Plan |
|-------|-------|-------|----------|
| 6 - Observability Foundation | 3/3 | 12min | 4min |
| 7 - Two-Tier Time Wheel | 3/3 | 15min | 5min |
| 8 - WebSocket Dispatch and Control Plane | 3/3 | 11min | 3.7min |
| 9 - DAG Runtime Resolution | 3/3 | 17min | 5.7min |
| 9.1 - Integration & Metrics Polish | 3/3 | 22min | 7.3min |
| 10 - Backpressure | 2/2 | 17min | 8.5min |
| 11 - History API | 2/2 | 6min | 3min |
| 12 - Data Retention | 2/2 | 8min | 4min |
| 13 - Backpressure & Metrics Wiring | 2/2 | 5min | 2.5min |

## Accumulated Context

### Decisions

Decisions are logged in PROJECT.md Key Decisions table.
v1.0 decisions archived -- see milestones/v1.0-ROADMAP.md for full history.

v1.1 architectural constraints:
- Executors are stateless and never touch DB; scheduler owns all DB interaction
- PostgreSQL remains source of truth; memory structures rebuild from DB on restart/rebalance
- gorilla/websocket v1.5.3 selected over coder/websocket (STACK.md rationale)
- prometheus/client_golang v1.21.1 for metrics; label allowlist enforced at registration
- Desc.String() regex adapted for v1.21.1 format (curly braces, comma-separated labels)
- OpsServer exposes Handler() for httptest-based testing without port binding
- Context-based logging via WithCorrelation + LogFromContext pattern for correlation propagation
- Hot-path at DEBUG level, cold-path at INFO level per CONTEXT.md guidance
- QueueDepth gauge incremented in materializer, decremented in dispatcher (approximate, converges on restart)
- [Phase 06]: partition_id added at per-job level in recovery scanner since scanner handles multiple partitions simultaneously
- [Phase 07]: PromotionEntry defined in repository package (not scheduler) to avoid circular imports, following DueSchedule pattern
- [Phase 07]: Promoter returns PromotionEntry slices via Promote() -- decoupled from TimeWheel for WheelManager integration
- [Phase 07]: JobStateSkipped added as terminal state with queued->skipped FSM transition for dispatch-time skip tracking
- [Phase 07]: WheelConfig defaults: PromotionWindow=2m, DispatchQueueDepth=5000, RebalanceGracePeriod=45s, PromotionPollInterval=10s
- [Phase 07]: TimeWheel uses Job.CreatedAt for FIFO slot ordering and promoted map for job ID dedup
- [Phase 07]: RecoveryScanner interface defined in scheduler package to avoid circular import with dispatch
- [Phase 08]: gorilla/websocket v1.5.3 for server-side hub; hub pattern (single goroutine + channels) instead of mutex
- [Phase 08]: ResultHandler interface decouples hub from persistence layer; executor declares identity in Register, not token
- [Phase 08]: Grace period timer events flow through hub channel to prevent race with reconnect registration
- [Phase 07]: Materializer uses PromoterNotifier when non-nil, falls back to direct dispatcher for backward compat
- [Phase 08]: Non-blocking semaphore acquire for instant hint rejection at capacity; command dedup map with 10min expiry
- [Phase 08]: Client reconnect uses exponential backoff (1s start, 2x, 30s cap) with random jitter [0, backoff/2)
- [Phase 08]: TTLSeconds=0 treated as infinite TTL (never expired) for control commands
- [Phase 08]: CommandHub interface decouples control package from concrete ExecutorHub (dependency inversion)
- [Phase 08]: Dispatch queue drain routes through ExecutorHub, falls back to in-process dispatcher if no WS executors
- [Phase 08]: wsResultHandler bridges WS results to same transactional DB path as in-process dispatcher
- [Phase 09]: No FKs from job_dependencies to jobs (hash-partitioned, consistent with dead_letters Phase 1 decision)
- [Phase 09]: Per-edge gate_mode in job_dependencies (all/any/threshold) per user locked decision
- [Phase 09]: validateEdge validates gate_mode and threshold_count > 0 at insertion time (fail fast)
- [Phase 09]: Priority boost hardcoded at 10 for pending_deps->queued transitions (modest, avoids starvation)
- [Phase 09]: CompletionHook set via SetCompletionHook setter (not constructor) for backward compat
- [Phase 09]: Cascade depth tracked via internal onJobCompletedAtDepth for correct recursive propagation
- [Phase 09]: JobStateUpdater extracted to repository package (not main.go adapter) for clean separation
- [Phase 09]: force_resolve uses colon-separated jobID:scheduleID in target_id, bypasses WebSocket dispatch
- [Phase 09]: DAG sweep shutdown after dispatcher stop for final cascade processing
- [Phase 09.1]: PendingDepsGauge centralized in TransitionJobInTx with if-newState/if-expectedState guards
- [Phase 09.1]: hintTenants map in hub for tenant_id propagation to HintsAcked metric
- [Phase 09.1]: ControlCommandsIssued recorded at both Accept return paths (normal + force_resolve)
- [Phase 09.1]: DrainTimeout defaults to 30s, configurable via wheel.drain_timeout
- [Phase 09.1]: Drain goroutine done-channel pattern: defer close(drainDone), caller select-waits with timeout
- [Phase 09.1]: Hub retains struct logger with manual executor_id fields (hybrid pattern, no ctx threading through event loop)
- [Phase 09.1]: CI grep check on maintained file list for bare slog regression prevention (scripts/check-bare-slog.sh)
- [Phase 10]: Hysteresis state machine with dual thresholds (high/low water) and minimum hold time prevents flapping
- [Phase 10]: QueueDepthTracker uses sync.Map + atomic.Int64 for lock-free per-tenant counters with floor-at-zero
- [Phase 10]: Global ceiling (10,000 total queued jobs) suppresses ALL tenants as system-level protection
- [Phase 10]: Zero-value backpressure overrides in TenantQuotaConfig mean 'use system default'
- [Phase 10]: executor_id added to AllowedLabels for executor slot metrics (bounded <100, low cardinality)
- [Phase 10]: bpChecker/depthTracker nil-safe optional fields: nil = no backpressure (backward compat)
- [Phase 10]: HintAckMessage InFlight/MaxSlots with omitempty for backward compat with old executors
- [Phase 10]: Stale capacity threshold = 2x PingInterval; zero lastCapacityAt not treated as stale
- [Phase 10]: Executor sends len(sem) as InFlight approximation for capacity-based routing
- [Phase 11]: Cursor-based pagination with (scheduled_time, job_id) composite key for stable descending ordering
- [Phase 11]: limit+1 fetch pattern for has_more instead of COUNT(*) OVER() to avoid full-scan cost on hash-partitioned tables
- [Phase 11]: scanHistoryJobRow defined in history.go (matching scanJobRow column order) since scanJobRow is unexported
- [Phase 11]: CursorEnvelope separate type from Envelope -- avoids modifying existing offset-based endpoints
- [Phase 11]: Status validation against all 11 domain.JobState constants with explicit error listing
- [Phase 11]: schedule_id required query param on GetJobDetail for partition routing efficiency
- [Phase 12]: TTL defaults only apply when entire retention section is unconfigured; explicit TTL=0 disables purging
- [Phase 12]: Batched DELETE uses IN (SELECT ... LIMIT) pattern for bounded memory and lock duration
- [Phase 12]: Runs purged before jobs to respect FK constraint (runs -> jobs)
- [Phase 12]: entity_type added to AllowedLabels for retention metrics (bounded: 5 entity types)
- [Phase 12]: AcquireNamed parameterizes resource_type/resource_id for non-partition singleton coordination
- [Phase 12]: Reaper shutdown after DAG sweep, before recovery scanner (uses leases, must stop before lease manager)
- [Phase 12]: No immediate startup purge; ticker fires after first PurgeInterval elapses
- [Phase 13]: ResultMessage.TenantID uses json:"-" tag -- server-injected, never serialized from executor wire protocol
- [Phase 13]: hintJobs reverse-lookup map (hintID->jobID) for O(1) cleanup instead of iterating inflight map
- [Phase 13]: Removed buggy delete(hintTenants, jobID) in handleResult -- was no-op on hintID-keyed map
- [Phase 13]: BP components created after metrics registry, before pools (minimal dependency surface)
- [Phase 13]: nil TenantConfigResolver for BackpressureMonitor -- no per-tenant overrides in v1.1
- [Phase 13]: completionHook.OnJobCompleted receives result.TenantID (was empty string)

### Pending Todos

None.

### Blockers/Concerns

- Recovery path uses default retry policy instead of schedule-configured (tech debt from v1.0)
- ARCHITECTURE.md recommends coder/websocket but STACK.md (more recent) recommends gorilla -- gorilla is correct

### Quick Tasks Completed

| # | Description | Date | Commit | Directory |
|---|-------------|------|--------|-----------|
| 1 | generate git ignore file and MIT license and readme | 2026-02-24 | ceb4988 | [1-generate-git-ignore-file-and-mit-license](./quick/1-generate-git-ignore-file-and-mit-license/) |

## Session Continuity

Last session: 2026-02-27
Stopped at: Completed 13-02-PLAN.md (Production BP wiring, env overrides, QueueDepth bug fix)
Next step: Phase 13 complete. Next gap closure phase or milestone wrap-up.
