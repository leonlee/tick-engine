---
phase: 10-backpressure
plan: 01
subsystem: backpressure
tags: [prometheus, hysteresis, atomic-counters, state-machine, queue-depth]

# Dependency graph
requires:
  - phase: 06-observability-foundation
    provides: "Prometheus registry with label allowlist validation"
  - phase: 09.1-integration-metrics-polish
    provides: "QueueDepth gauge, correlation logging patterns"
provides:
  - "BackpressureMonitor hysteresis state machine with ShouldSuppress API"
  - "QueueDepthTracker with per-tenant atomic counters and global counter"
  - "BackpressureConfig with system-wide defaults and TICK_BACKPRESSURE_* env var support"
  - "TenantQuotaConfig backpressure override fields"
  - "5 new Prometheus metrics: BackpressureActive, BackpressureSuppressions, BackpressureDuration, ExecutorAvailableSlots, ExecutorMaxSlots"
  - "QueueDepthQuerier and QueueDepthChecker interfaces for materializer integration"
  - "TenantConfigResolver interface for per-tenant threshold resolution"
affects: [10-02-materializer-integration, 11-history-api]

# Tech tracking
tech-stack:
  added: []
  patterns: [hysteresis-state-machine, atomic-counter-tracker, injectable-clock-testing]

key-files:
  created:
    - internal/backpressure/config.go
    - internal/backpressure/config_test.go
    - internal/backpressure/tracker.go
    - internal/backpressure/tracker_test.go
    - internal/backpressure/monitor.go
    - internal/backpressure/monitor_test.go
  modified:
    - internal/observability/metrics.go
    - internal/observability/metrics_test.go
    - internal/config/config.go
    - internal/domain/tenant.go
    - internal/domain/tenant_test.go

key-decisions:
  - "Hysteresis state machine with dual thresholds (high/low water) and minimum hold time prevents flapping"
  - "QueueDepthTracker uses sync.Map + atomic.Int64 for lock-free per-tenant counters"
  - "Floor-at-zero semantics on Dec: concurrent access may drift positive but never negative"
  - "Global ceiling (10,000 total queued jobs) suppresses ALL tenants as system-level protection"
  - "Zero-value backpressure overrides in TenantQuotaConfig mean 'use system default' (no sentinel needed)"
  - "executor_id added to AllowedLabels for ExecutorAvailableSlots/MaxSlots metrics"

patterns-established:
  - "Injectable clock pattern: monitor.now = func() time.Time for deterministic testing"
  - "Interface-driven monitor: QueueDepthQuerier for depth reads, TenantConfigResolver for threshold overrides"
  - "Hysteresis state machine: StateNormal/StateActive with hold time to prevent oscillation"

requirements-completed: [BKPR-01, BKPR-03]

# Metrics
duration: 5min
completed: 2026-02-26
---

# Phase 10 Plan 01: Backpressure Foundation Summary

**Hysteresis-based backpressure state machine with per-tenant atomic queue depth tracking, dual-threshold suppression, and 5 new Prometheus metrics**

## Performance

- **Duration:** 5 min
- **Started:** 2026-02-26T10:15:37Z
- **Completed:** 2026-02-26T10:20:22Z
- **Tasks:** 2
- **Files modified:** 11

## Accomplishments
- BackpressureMonitor hysteresis state machine with Normal/Active states, high/low water thresholds, and minimum hold time
- QueueDepthTracker with atomic per-tenant counters, global counter, floor-at-zero semantics, and Prometheus gauge sync
- BackpressureConfig with validated system defaults (1000/500/10000/10s) and TICK_BACKPRESSURE_* env var support
- Per-tenant threshold overrides via TenantQuotaConfig.BackpressureHighWater/LowWater fields
- Global ceiling at 10,000 total queued jobs suppresses all tenants
- 5 new Prometheus metrics registered and passing allowlist validation

## Task Commits

Each task was committed atomically:

1. **Task 1: Backpressure config, domain extension, metrics, and QueueDepthTracker** - `33b694d` (feat)
2. **Task 2: BackpressureMonitor hysteresis state machine** - `c109bcc` (feat)

## Files Created/Modified
- `internal/backpressure/config.go` - BackpressureConfig with 4 fields, DefaultConfig, Validate
- `internal/backpressure/config_test.go` - 6 config validation tests
- `internal/backpressure/tracker.go` - QueueDepthTracker with Inc/Dec/Get/Global/Reset, QueueDepthQuerier interface
- `internal/backpressure/tracker_test.go` - 7 tracker tests including concurrent access with race detector
- `internal/backpressure/monitor.go` - BackpressureMonitor with hysteresis state machine, ShouldSuppress, ResetTenant
- `internal/backpressure/monitor_test.go` - 13 monitor tests with mock depth querier and fake clock
- `internal/observability/metrics.go` - 5 new Phase 10 metrics, executor_id in AllowedLabels
- `internal/observability/metrics_test.go` - Extended allowlist validation test to cover new metrics
- `internal/config/config.go` - Backpressure section in Config, env callback, defaults, validation
- `internal/domain/tenant.go` - BackpressureHighWater/LowWater fields on TenantQuotaConfig
- `internal/domain/tenant_test.go` - Backpressure field parsing tests

## Decisions Made
- Floor-at-zero semantics for QueueDepthTracker: concurrent access may drift positive but never negative, converges on Reset
- Injectable clock pattern (monitor.now) for deterministic testing without sleeps
- Global ceiling check runs before per-tenant hysteresis to provide system-level protection
- executor_id added to AllowedLabels (bounded <100 executors, low cardinality)

## Deviations from Plan

None - plan executed exactly as written.

## Issues Encountered
None

## User Setup Required
None - no external service configuration required.

## Next Phase Readiness
- BackpressureMonitor ready for materializer integration (Plan 02)
- QueueDepthTracker ready to replace direct QueueDepth gauge manipulation
- All interfaces (QueueDepthQuerier, QueueDepthChecker, TenantConfigResolver) defined for dependency injection

---
*Phase: 10-backpressure*
*Completed: 2026-02-26*
