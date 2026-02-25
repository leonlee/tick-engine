---
phase: 06-observability-foundation
plan: 01
subsystem: observability
tags: [prometheus, metrics, health-check, ops-server, label-allowlist]

# Dependency graph
requires:
  - phase: 05-dispatch-execution
    provides: "Core scheduler and dispatcher that metrics will instrument"
provides:
  - "Custom Prometheus registry with te_ prefix and label allowlist enforcement"
  - "7 metric definitions: DueLag, JobLatency, RetryTotal, MisfireTotal, LeaseChurnTotal, QueueDepth, WebSocketConnections"
  - "Ops HTTP server with /metrics, /healthz, /readyz endpoints"
  - "RegisterMetrics function for centralized metric registration"
affects: [07-two-tier-time-wheel, 08-websocket-dispatch, 09-dag-runtime, 10-backpressure, 11-history-api, 12-data-retention]

# Tech tracking
tech-stack:
  added: [prometheus/client_golang v1.21.1, prometheus/promhttp]
  patterns: [custom-registry-wrapper, allowlist-enforcement, panic-on-violation, separate-ops-server]

key-files:
  created:
    - internal/observability/metrics.go
    - internal/observability/metrics_test.go
    - internal/observability/server.go
    - internal/observability/server_test.go
  modified:
    - go.mod
    - go.sum

key-decisions:
  - "Used regex parsing of Desc.String() for label extraction -- adapted regex for v1.21.1 format (curly braces, comma-separated) vs older format (square brackets)"
  - "Exposed Handler() method on OpsServer for httptest-based testing without port binding"

patterns-established:
  - "Registry.MustRegister validates te_ prefix and label allowlist before delegating to prometheus.Registry"
  - "Metrics defined as package-level vars in observability/metrics.go, registered centrally via RegisterMetrics"
  - "Ops server on separate port from API server, uses custom registry to exclude Go runtime metrics"

requirements-completed: [OBSV-01, OBSV-03, OBSV-04]

# Metrics
duration: 4min
completed: 2026-02-25
---

# Phase 6 Plan 01: Metrics Registry and Ops Server Summary

**Prometheus metrics registry with te_ prefix/label allowlist enforcement, 7 metric definitions, and ops HTTP server with /metrics, /healthz, /readyz**

## Performance

- **Duration:** 4 min
- **Started:** 2026-02-25T04:36:58Z
- **Completed:** 2026-02-25T04:41:08Z
- **Tasks:** 2
- **Files modified:** 6

## Accomplishments
- Custom Registry wrapper that panics at registration time on invalid metric names or labels, catching cardinality issues in CI
- All 7 Phase 6 metrics defined and registered: DueLag, JobLatency, RetryTotal, MisfireTotal, LeaseChurnTotal, QueueDepth, WebSocketConnections
- Ops HTTP server with /metrics (Prometheus scrape), /healthz (liveness), /readyz (readiness) on configurable address
- 13 comprehensive tests covering allowlist enforcement, prefix validation, metric registration, endpoint behavior, and runtime metric exclusion

## Task Commits

Each task was committed atomically:

1. **Task 1: Create metrics registry with allowlist enforcement and metric definitions** - `860a197` (feat)
2. **Task 2: Create ops HTTP server with /metrics, /healthz, /readyz endpoints** - `3ddc7d9` (feat)

## Files Created/Modified
- `internal/observability/metrics.go` - Registry wrapper with allowlist enforcement, 7 metric definitions, RegisterMetrics function
- `internal/observability/metrics_test.go` - 8 tests for registry validation (allowlist rejection, prefix rejection, valid registration, extraction helpers, comprehensive label audit)
- `internal/observability/server.go` - OpsServer with /metrics, /healthz, /readyz handlers
- `internal/observability/server_test.go` - 5 tests for all endpoints including runtime metric exclusion
- `go.mod` - Added prometheus/client_golang v1.21.1
- `go.sum` - Updated checksums

## Decisions Made
- Adapted Desc.String() regex patterns for prometheus/client_golang v1.21.1 format -- the format uses `variableLabels: {name1,name2}` (curly braces, comma-separated) rather than the `[{name1} {name2}]` format documented in older versions
- Exposed `Handler()` method on OpsServer to enable httptest-based testing without real port binding

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 1 - Bug] Fixed Desc.String() regex patterns for v1.21.1**
- **Found during:** Task 1
- **Issue:** RESEARCH.md provided regex patterns based on an older prometheus/client_golang Desc.String() format (`variableLabels: [{name} {name}]`). In v1.21.1 the actual format is `variableLabels: {name,name}`.
- **Fix:** Updated `varLabelRe` to match curly braces instead of square brackets, replaced `labelNameRe` approach with simple comma-split parsing
- **Files modified:** internal/observability/metrics.go
- **Verification:** All label extraction tests pass, allowlist enforcement works correctly
- **Committed in:** 860a197 (Task 1 commit)

---

**Total deviations:** 1 auto-fixed (1 bug)
**Impact on plan:** Essential fix for correctness. Without it, label validation would silently pass all metrics (no labels extracted = nothing to reject).

## Issues Encountered
None beyond the Desc.String() format deviation documented above.

## User Setup Required
None - no external service configuration required.

## Next Phase Readiness
- Metrics infrastructure ready for all subsequent v1.1 phases to instrument against
- Ops server ready for integration into main.go (wiring deferred to plan 06-02 or later)
- WebSocketConnections gauge registered but at zero until Phase 8

## Self-Check: PASSED

- All 5 created files exist on disk
- Commit 860a197 (Task 1) verified in git log
- Commit 3ddc7d9 (Task 2) verified in git log
- All 13 tests pass (`go test ./internal/observability/... -v -count=1`)
- `go vet ./internal/observability/...` reports no issues
- No `promauto` or `DefaultRegisterer` imports in package

---
*Phase: 06-observability-foundation*
*Completed: 2026-02-25*
