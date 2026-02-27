---
phase: 12-data-retention
verified: 2026-02-27T12:07:00Z
status: passed
score: 17/17 must-haves verified
re_verification: false
---

# Phase 12: Data Retention Verification Report

**Phase Goal:** The system automatically purges old data to prevent unbounded storage growth while preserving recent history and audit trails
**Verified:** 2026-02-27T12:07:00Z
**Status:** passed
**Re-verification:** No — initial verification

## Goal Achievement

### Observable Truths

All must-haves are drawn directly from Plan 01 and Plan 02 frontmatter `must_haves.truths` fields.

#### Plan 01 Truths

| # | Truth | Status | Evidence |
|---|-------|--------|----------|
| 1 | RetentionConfig has three independent TTL fields (jobs, dead_letters, audit_log) with correct defaults | VERIFIED | `internal/config/config.go`: JobTTL=720h, DeadLetterTTL=2160h, AuditLogTTL=8760h. TestRetentionConfig_Defaults passes. |
| 2 | TTL=0 disables retention for that entity type | VERIFIED | Section-aware defaults pattern in config.go; TestRetentionConfig_TTLZeroDisables passes; reaper.go skips entity when TTL=0. |
| 3 | ReaperStore interface defines purge methods for all five entity types (runs, jobs, dead_letters, audit_log, job_dependencies) | VERIFIED | `internal/retention/reaper_store.go` lines 14-20: interface with 5 methods confirmed. |
| 4 | PgReaperStore implements batched DELETE queries with LIMIT for each entity type | VERIFIED | All 5 methods use `IN (SELECT ... LIMIT $2)` pattern. reaper_store.go lines 36-106. |
| 5 | Runs are purged before jobs in the SQL to respect FK constraint | VERIFIED | In reaper.go purge(), runs appended before jobs in entities slice (lines 121-124). TestReaper_PurgesInCorrectOrder passes with expected order [runs, jobs, deps, dead_letters, audit_log]. |
| 6 | Audit log delete trigger is removed via migration so reaper can delete old entries | VERIFIED | `internal/storage/migrations/20260227100001_drop_audit_log_delete_trigger.sql` exists with valid goose Up/Down sections. |
| 7 | entity_type label is in AllowedLabels and retention metrics are registered | VERIFIED | `internal/observability/metrics.go`: `"entity_type": {}` in AllowedLabels (line 36). RetentionRowsDeleted and RetentionPurgeDuration defined and registered. TestAllDefinedMetricsUseAllowedLabels/RetentionRowsDeleted passes. |

#### Plan 02 Truths

| # | Truth | Status | Evidence |
|---|-------|--------|----------|
| 8 | Reaper acquires a dedicated lease before each purge cycle and skips if another node holds it | VERIFIED | TryPurge() calls AcquireNamed; on ErrLeaseHeldByOther returns silently. TestReaper_SkipsWhenLeaseHeld passes. |
| 9 | Reaper waits for the first interval before purging (no immediate startup purge) | VERIFIED | Run() uses time.NewTicker which fires after first interval; no call to TryPurge before ticker fires. |
| 10 | Reaper purges runs before jobs to respect FK constraint | VERIFIED | entityPurge slice built with runs, jobs, job_dependencies first (reaper.go lines 121-124). |
| 11 | Each entity type uses its own TTL (jobs 30d, dead_letters 90d, audit_log 365d) | VERIFIED | Three separate cutoffs computed from cfg.JobTTL, cfg.DeadLetterTTL, cfg.AuditLogTTL in purge(). |
| 12 | TTL=0 skips purge for that entity type | VERIFIED | purge() checks `if r.cfg.JobTTL > 0` / `if r.cfg.DeadLetterTTL > 0` / `if r.cfg.AuditLogTTL > 0`. TestReaper_TTLZeroSkipsEntity passes. |
| 13 | Purge cycles are capped at MaxBatchesPerCycle batches with BatchSleepMs between batches | VERIFIED | purgeBatches() loops up to MaxBatchesPerCycle (line 204); sleeps BatchSleepMs between batches (line 224). TestReaper_MaxBatchesCap passes. |
| 14 | Reaper emits RetentionRowsDeleted counter and RetentionPurgeDuration histogram | VERIFIED | purge() calls RetentionPurgeDuration.Observe() and RetentionRowsDeleted.WithLabelValues().Add(). TestReaper_MetricsEmitted passes. |
| 15 | Summary log per purge cycle reports total rows deleted per entity type | VERIFIED | purge() logs "purge cycle complete" with runs/jobs/dead_letters/audit_log/dependencies counts (lines 187-194). |
| 16 | Reaper starts with engine and stops on context cancellation | VERIFIED | main.go section 6.9 starts reaper via `go reaper.Run(reaperCtx)`; cancelReaper() called in shutdown sequence. TestReaper_StopsOnContextCancel passes (< 1s). |
| 17 | AcquireNamed method on LeaseStore accepts arbitrary resource_type and resource_id | VERIFIED | `internal/partition/lease_store.go` AcquireNamed signature: `(ctx, resourceType, resourceID, holderID string, ttl time.Duration)`. Integration tests exist (skipped without DB — expected). |

**Score:** 17/17 truths verified

### Required Artifacts

#### Plan 01 Artifacts

| Artifact | Min Lines | Status | Details |
|----------|-----------|--------|---------|
| `internal/retention/reaper_store.go` | 80 | VERIFIED | 107 lines; ReaperStore interface + PgReaperStore with 5 batched DELETE methods |
| `internal/retention/reaper_store_test.go` | 40 | VERIFIED | 107 lines; interface compliance, config defaults, TTL=0, metrics registration tests |
| `internal/config/config.go` | — | VERIFIED | Contains `RetentionConfig` struct (7 fields) and `Retention RetentionConfig` in Config |
| `internal/observability/metrics.go` | — | VERIFIED | Contains `RetentionRowsDeleted` CounterVec and `RetentionPurgeDuration` Histogram |
| `internal/storage/migrations/20260227100001_drop_audit_log_delete_trigger.sql` | — | VERIFIED | Valid goose Up (DROP TRIGGER) and Down (CREATE TRIGGER) sections |

#### Plan 02 Artifacts

| Artifact | Min Lines | Status | Details |
|----------|-----------|--------|---------|
| `internal/retention/reaper.go` | 100 | VERIFIED | 230 lines; Reaper struct, Run/TryPurge/purge/purgeBatches, LeaseAcquirer interface |
| `internal/retention/reaper_test.go` | 80 | VERIFIED | 262 lines; 6 tests covering purge order, lease skip, TTL=0, max batches, context cancel, metrics |
| `internal/partition/lease_store.go` | — | VERIFIED | Contains AcquireNamed method with parameterized resource_type/resource_id |
| `cmd/tick-engine/main.go` | — | VERIFIED | Contains `retention.NewReaper` (line ~355), `go reaper.Run(reaperCtx)`, `cancelReaper()` in shutdown |

### Key Link Verification

#### Plan 01 Key Links

| From | To | Via | Status | Details |
|------|----|-----|--------|---------|
| `internal/retention/reaper_store.go` | `pgxpool.Pool` | constructor injection | WIRED | `NewPgReaperStore(pool *pgxpool.Pool)` at line 28; pool stored and used in Exec calls |
| `internal/observability/metrics.go` | `AllowedLabels` | entity_type added to allowlist | WIRED | `"entity_type": {}` present in AllowedLabels map |

#### Plan 02 Key Links

| From | To | Via | Status | Details |
|------|----|-----|--------|---------|
| `internal/retention/reaper.go` | `internal/retention/reaper_store.go` | ReaperStore interface injection | WIRED | `store ReaperStore` field; constructor accepts `store ReaperStore`; all 5 methods called in purge() |
| `internal/retention/reaper.go` | `internal/partition/lease_store.go` | LeaseAcquirer interface for AcquireNamed | WIRED | `LeaseAcquirer` interface defined in reaper.go; AcquireNamed called in TryPurge(); partition.ErrLeaseHeldByOther imported |
| `internal/retention/reaper.go` | `internal/observability/metrics.go` | RetentionRowsDeleted and RetentionPurgeDuration | WIRED | `observability.RetentionPurgeDuration.Observe()` and `observability.RetentionRowsDeleted.WithLabelValues().Add()` called in purge() |
| `cmd/tick-engine/main.go` | `internal/retention/reaper.go` | NewReaper constructor + go reaper.Run(ctx) | WIRED | `retention.NewReaper(...)` at section 6.9; `go reaper.Run(reaperCtx)`; `cancelReaper()` in shutdown |

### Requirements Coverage

| Requirement | Source Plans | Description | Status | Evidence |
|-------------|-------------|-------------|--------|---------|
| RETN-01 | 12-01, 12-02 | Background process deletes completed jobs/runs older than configurable TTL (default 30 days) in batches | SATISFIED | PgReaperStore.PurgeTerminalJobs/PurgeTerminalRuns with batched DELETEs; JobTTL defaults to 720h (30 days); Reaper.Run on configurable PurgeInterval |
| RETN-02 | 12-01, 12-02 | Dead-letter entries retained 90 days, audit log 365 days, with separate configurable TTLs | SATISFIED | DeadLetterTTL defaults to 2160h (90 days); AuditLogTTL defaults to 8760h (365 days); each uses independent cutoff in purge(); TTL=0 disables independently |

Both RETN-01 and RETN-02 are marked Complete in REQUIREMENTS.md. No orphaned requirements.

### Anti-Patterns Found

No anti-patterns detected.

| File | Pattern | Severity | Result |
|------|---------|----------|--------|
| `internal/retention/*.go` | TODO/FIXME/placeholder | — | None found |
| `internal/retention/*.go` | return null / empty stubs | — | None found |

### Human Verification Required

One item cannot be verified without a live PostgreSQL cluster:

#### 1. Multi-node Lease Exclusion

**Test:** Start two engine instances against the same database. Observe that only one logs "purge cycle complete" per interval while the other logs "reaper lease held by another node, skipping purge cycle".
**Expected:** Exactly one node runs the purge per interval; no double-purge.
**Why human:** Requires a real PostgreSQL instance and two concurrent engine processes. The `TestAcquireNamed_RejectHeldByOther` integration test exists but is skipped in this environment (no DB).

This does not block the `passed` status — the code path for ErrLeaseHeldByOther is tested at the unit level (TestReaper_SkipsWhenLeaseHeld passes), and the AcquireNamed SQL uses the same proven CAS INSERT...ON CONFLICT pattern as the existing Acquire method.

### Build and Test Results

| Check | Result |
|-------|--------|
| `go build ./...` | PASS |
| `go test ./internal/retention/... -count=1` | PASS (10/10 tests) |
| `go test ./internal/observability/... -run TestAllDefinedMetrics` | PASS (RetentionRowsDeleted + RetentionPurgeDuration subtests pass) |
| `go test ./internal/partition/... -run TestAcquireNamed` | SKIP (integration tests, no DB available — expected) |
| `bash scripts/check-bare-slog.sh` | PASS (reaper.go included in HOT_PATH_FILES, uses correlation logging) |

### Gaps Summary

No gaps. All 17 must-have truths are verified, all 9 artifacts are substantive and wired, all 4 key links are connected, and both requirements are satisfied with evidence in the actual codebase.

---

_Verified: 2026-02-27T12:07:00Z_
_Verifier: Claude (gsd-verifier)_
