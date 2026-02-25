# Phase 9: DAG Runtime Resolution - Context

**Gathered:** 2026-02-25
**Status:** Ready for planning

<domain>
## Phase Boundary

Jobs with upstream dependencies are held in `pending_deps` state until their dependencies resolve, enabling multi-step workflows with configurable gate logic (all/any/threshold). This phase implements dependency resolution, failure propagation, timeout handling, and the `pending_deps`/`dep_failed` state transitions. DAG definition and workflow submission APIs are separate concerns.

</domain>

<decisions>
## Implementation Decisions

### Gate configuration
- Gate mode (all/any/threshold) is defined per-dependency-edge, not per-job
- Default gate mode is "all" if not explicitly specified on an edge
- Threshold mode uses explicit count (e.g., threshold:3), not percentages
- Gate configuration is validated at DAG/workflow submission time — reject invalid configs early (e.g., threshold:5 when only 3 upstreams)

### Failure propagation
- In "all" gate mode: immediate dep_failed as soon as one upstream fails (no point waiting)
- dep_failed cascades to further downstream jobs in the chain
- In "any" gate mode: keep waiting as long as any upstream is still running — only dep_fail when ALL upstreams have failed
- Upstream failure details (which upstream failed and why) are attached to the dep_failed downstream job's metadata

### Timeout behavior
- Timeouts are per-job with a global default of 30 minutes
- Individual jobs can override the default timeout
- Timeout detection uses a periodic sweep (background goroutine scanning pending_deps jobs) rather than per-job timers
- Sweep interval: 10 seconds

### State transitions
- `dep_failed` is a terminal state — to retry, resubmit the workflow or the failed upstream
- Force-resolve available via control plane API — admin can manually unblock a job from pending_deps to queued
- Jobs transitioning from pending_deps to queued get a priority boost (they've already been waiting)
- `pending_deps` state is fully visible in job status queries and metrics (count of pending_deps jobs, which upstreams they're waiting on)

### Claude's Discretion
- Internal data structures for tracking dependency state
- Resolution algorithm implementation details
- How force-resolve integrates with existing Phase 8 control plane endpoints
- Sweep goroutine lifecycle management

</decisions>

<specifics>
## Specific Ideas

No specific requirements — open to standard approaches

</specifics>

<deferred>
## Deferred Ideas

None — discussion stayed within phase scope

</deferred>

---

*Phase: 09-dag-runtime-resolution*
*Context gathered: 2026-02-25*
