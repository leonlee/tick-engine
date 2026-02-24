# Project State

## Project Reference

See: .planning/PROJECT.md (updated 2026-02-21)

**Core value:** Tasks fire reliably at the right time with at-least-once delivery, even under node failures and partition rebalancing
**Current focus:** Phase 05.1: HandlerRef Persistence Fix

## Current Position

Phase: 05.1 (HandlerRef Persistence Fix)
Plan: 1 of 1 in current phase
Status: Complete
Last activity: 2026-02-24 -- Completed 05.1-01-PLAN.md (HandlerRef persistence fix)

Progress: [████████████████] 100%

## Performance Metrics

**Velocity:**
- Total plans completed: 24
- Average duration: 4min
- Total execution time: 1.78 hours

**By Phase:**

| Phase | Plans | Total | Avg/Plan |
|-------|-------|-------|----------|
| 1 - Schema and Domain Foundation | 3/3 | 10min | 3min |
| 2 - Partition Lease Infrastructure | 4/4 | 20min | 5min |
| 3 - Schedule Management API | 5/5 | 18min | 4min |
| 3.1 - Cross-Phase Integration Wiring | 2/2 | 8min | 4min |
| 3.2 - v1.0 Integration Polish | 1/1 | 3min | 3min |
| 4 - Occurrence Materialization | 3/3 | 17min | 6min |

| 5 - Job Execution | 5/5 | 21min | 4min |
| 5.1 - HandlerRef Persistence Fix | 1/1 | 4min | 4min |

**Recent Trend:**
- Last 5 plans: 05-02 (3min), 05-03 (6min), 05-04 (7min), 05-05 (2min), 05.1-01 (4min)
- Trend: Stable

*Updated after each plan completion*
| Phase 05 P01 | 3min | 2 tasks | 5 files |
| Phase 05 P02 | 3min | 2 tasks | 3 files |
| Phase 05 P03 | 6min | 2 tasks | 3 files |
| Phase 05 P04 | 7min | 2 tasks | 7 files |
| Phase 05 P05 | 2min | 2 tasks | 4 files |
| Phase 05.1 P01 | 4min | 2 tasks | 5 files |

## Accumulated Context

### Decisions

Decisions are logged in PROJECT.md Key Decisions table.
Recent decisions affecting current work:

- [Roadmap]: 9-phase build order derived from architecture dependency chains (schema -> leases -> API -> materialization -> executor -> time wheel -> websocket -> deps -> observability)
- [Roadmap]: Correctness path (DB-only) proven before optimization layers (time wheel, WebSocket)
- [Roadmap]: DAG definition (API + cycle detection) in Phase 3; runtime resolution deferred to Phase 8
- [01-01]: timestamptz for all timestamp columns; ULIDs as TEXT; 16 hash partitions for jobs/runs
- [01-01]: No tenant_id on leases; retry_config as JSONB in schedule_definitions
- [01-01]: Partition count resolved to 16 (powers-of-2 default, tunable at deploy time)
- [01-03]: Smart env callback for koanf maps TICK_DB_MAX_CONNS to db.max_conns (known pitfall avoided)
- [01-03]: Lease pool falls back to general DB URL if LeasePoolURL is empty
- [01-03]: Migration runner uses separate sql.Open("pgx") connection, not runtime pgxpool (goose requirement)
- [Phase 01-02]: Soft-delete restore: ScheduleState allows deleted -> active transition per CONTEXT.md
- [Phase 01-02]: No FSM for ScheduleDefinition, DeadLetter, AuditLog (immutable/terminal entities)
- [02-01]: Keep 16 DB hash partitions and 256 app partitions as independent layers
- [02-01]: RenewInterval default changed from 10s to 5s per CONTEXT.md locked decision
- [02-01]: ClusterConfig with 3s startup delay (within 2-5s range)
- [02-01]: AppPartitionCount on DBConfig rather than separate PartitionConfig struct
- [02-03]: Bootstrap node self-registers in FSM via Join (Raft bootstrap adds to config but not FSM)
- [02-03]: In-memory Raft with 50ms heartbeat/election for fast tests; BoltDB/TCP for production
- [02-03]: Ring rebuilt atomically via hashring.New swap under write lock (not incremental)
- [02-03]: Raft FSM onChange callback synchronously notifies downstream systems after membership mutation
- [02-02]: Convention-based FencedExec: caller writes WHERE fencing_token, helper checks RowsAffected
- [02-02]: All lease time operations use PostgreSQL NOW(), never Go time.Now()
- [02-02]: Release sets expires_at to NOW() - 1s for immediate re-acquisition
- [02-04]: Interface-based testing (LeaseManager, PartitionRing, MemberCounter) for fast unit tests without DB/Raft
- [02-04]: Passive rebalancing: stop tracking non-target partitions, no Release call, natural TTL expiry
- [02-04]: Bootstrap creates Ring before Node so ring exists when first FSM onChange fires
- [02-04]: ownedLease struct stores FencingToken + ExpiresAt for debug endpoint TTL display
- [03-01]: JSONB columns depends_on and labels use sensible defaults ([] and {} respectively)
- [03-01]: ScheduleStateArchived is terminal with no outbound transitions
- [03-01]: TenantQuotaConfig defaults: 1000 schedules, 100 concurrent jobs, 50 QPS, 10 burst
- [03-03]: TenantRepository interface in middleware package to avoid circular imports with repository
- [03-03]: Rate limiter uses non-blocking Allow(); quota headers on every response including rejected
- [03-03]: Content type enforcement only on POST/PATCH/PUT; GET/DELETE skip check
- [Phase 03-02]: Shared insertAuditInTx helper used by schedule repo methods and audit repo to avoid duplication
- [Phase 03-02]: QuotaRepository is stateless (no pool needed) -- operates only within caller-provided transactions
- [Phase 03-02]: Audit List builds WHERE clause dynamically from AuditFilters to support flexible querying
- [03-04]: Sorted DFS node iteration for deterministic cycle detection results across Go map key ordering
- [03-04]: Service methods accept quotaConfig as parameter (not loaded internally) for testability without tenant repo dependency
- [03-04]: Service-layer error types (ValidationError, QuotaExceededError, etc.) in service package, not domain
- [03-05]: GetQuotaInfoReadOnly on QuotaService manages its own transaction for read-only handler use
- [03-05]: BatchCreate/BatchDelete on ScheduleService for transactional all-or-nothing batch operations
- [03-05]: Centralized writeServiceError in handler package maps all error types to HTTP status codes
- [03.1-01]: AssignPartition returns error on invalid partition count (validation per CONTEXT.md locked decision)
- [03.1-01]: NewDependencies keeps *pgxpool.Pool parameter (not *postgres.Pools) -- API layer unaware of pool separation
- [03.1-01]: PartitionID set on both ScheduleDefinition and ScheduleState in all 4 creation paths
- [03.1-02]: Bootstrap mode auto-detected from JoinAddr: empty JoinAddr sets NodeConfig.Bootstrap=true
- [03.1-02]: Readiness flag on Dependencies struct (not global) -- testable and explicit
- [03.1-02]: 15-second shutdown timeout via context.WithTimeout for graceful drain
- [03.2-01]: Debug route registered in main.go (not server.go) to avoid coupling API to partition infrastructure
- [03.2-01]: nodeCounter adapter defined in main.go since it bridges cluster and partition packages
- [04-01]: IsInDSTGap accepts wall-clock components (year/month/day/hour/min/sec) not time.Time -- Go time.Date normalizes gap times making time.Time-based detection impossible
- [04-01]: Wall-clock interval arithmetic via UTC reference: extract components, add duration in UTC, reconstruct in target location to avoid DST interference
- [04-01]: Cron DST gap recovery: detect days skipped by robfig/cron Schedule.Next(), infer target hour/minute from adjacent days, generate gap-adjusted occurrence at zone transition end
- [04-02]: PartitionID added to Occurrence and Job domain structs to match DB schema partition_id column
- [04-02]: Key generation functions (DedupeKey, JobIdempotencyKey) in separate keys.go for shared access
- [04-02]: AdvanceCheckpointInTx returns error when RowsAffected is 0 (data integrity validation)
- [04-03]: TxBeginner interface abstracts pgxpool.Pool.Begin for testability -- mock returns mock pgx.Tx
- [04-03]: OccurrenceRepository satisfies both ScheduleQuerier and OccurrenceWriter interfaces -- single repo passed twice
- [04-03]: Materializer stopped before lease manager in shutdown sequence -- writes depend on lease ownership
- [Phase 04]: TxBeginner interface abstracts pgxpool.Pool.Begin for testability
- [Phase 04]: OccurrenceRepository satisfies both ScheduleQuerier and OccurrenceWriter -- single repo passed twice
- [Phase 04]: Materializer stopped before lease manager in shutdown -- writes depend on lease ownership
- [05-01]: Handler interface uses Result struct (not bare error) for structured failure reporting with error code, retryable flag, metadata
- [05-01]: JobContext.ExtendTimeout is non-blocking send to channel -- drops if Dispatcher not ready
- [05-01]: ParseRetryPolicy fills defaults for zero/missing fields rather than rejecting partial config
- [05-01]: ComputeRetryDelay uses iterative doubling loop (not bit shift) for overflow protection
- [05-01]: ShouldRetry checks failure mode first, then retryable flag, then max attempts, then retry window
- [05-02]: ClaimQueuedJobs sets last_heartbeat_at = NOW() during claim to establish initial heartbeat baseline
- [05-02]: DeadLetterJob accepts jobs in failed OR timed_out state (both valid pre-dead-letter terminal states)
- [05-02]: RetryJob updates scheduled_time to retryAt for correct position in claim ordering
- [05-02]: DeadLetterFilters default limit 50, max 200, with COUNT(*) OVER() for total count
- [05-02]: ReplayInTx verifies dead-letter existence before inserting new job to prevent orphaned replays
- [05-03]: DispatchRequest wraps job with RetryConfig and HandlerRef to avoid schema changes to jobs table
- [05-03]: Heartbeat goroutine per-job sends periodic UpdateHeartbeat; ExtendTimeout logged for observability in Phase 5
- [05-03]: processResult re-queries ListByJobID for accurate attempt count rather than trusting in-memory state
- [05-03]: failJobNoHandler immediately dead-letters with no run record (no execution attempt occurred)
- [05-03]: Recovery scanner uses batch processing with configurable pause to prevent retry storm (Pitfall 2)
- [05-03]: RunPeriodic adds 0-10s startup jitter to prevent thundering herd after cluster restart
- [05-04]: JobDispatcher interface passes handlerRef and retryConfig from ScheduleDefinition so Dispatcher avoids schedule lookup
- [05-04]: Dispatcher created before Materializer in main.go; Materializer stopped before Dispatcher in shutdown
- [05-04]: dispatcherAdapter in main.go bridges scheduler.JobDispatcher to dispatch.Dispatcher (not shared interface)
- [05-04]: RegisterDeadLetterRoutes function enables late-binding dead-letter routes without coupling API Dependencies to dispatch
- [05-04]: BulkReplay uses per-entry transactions (not single bulk tx) for partial progress on failures
- [05-04]: Recovery scanner runs as goroutine with context cancellation for clean shutdown
- [05-05]: HandlerRef placed between PartitionKey and State in Job struct to match DB column ordering convention
- [05.1-01]: No new files or interfaces needed -- four localized edits to existing code
- [05.1-01]: ReplayInTx keeps inline SQL (not refactored to use JobRepository.InsertInTx) to preserve repository isolation convention

### Pending Todos

None yet.

### Blockers/Concerns

- [Phase 1]: ~~sqlc vs hand-written pgx queries decision needed during storage layer implementation~~ RESOLVED: Hand-written pgx queries with interfaces (03-02)
- [Phase 1]: ~~Partition count initial value~~ RESOLVED: 16 partitions default (01-01)
- [Phase 2]: ~~Fencing token enforcement pattern~~ RESOLVED: Convention-based FencedExec with RowsAffected check (02-02)

## Session Continuity

Last session: 2026-02-24
Stopped at: Completed 05.1-01-PLAN.md (HandlerRef persistence fix) -- Phase 05.1 fully complete
Resume file: .planning/phases/05.1-handlerref-persistence-fix/05.1-01-SUMMARY.md
