# Phase 16: Dispatch Unification - Context

**Gathered:** 2026-03-02
**Status:** Ready for planning

<domain>
## Phase Boundary

Unify in-process and WebSocket dispatch behind a single Dispatcher interface with consistent backpressure tracking via QueueDepthTracker. Callers (time wheel, recovery scanner) dispatch through the unified interface without knowing which transport is used.

</domain>

<decisions>
## Implementation Decisions

### Interface contract
- Unified interface returns error: `Dispatch(ctx context.Context, req DispatchRequest) error`
- Dispatch-only interface — handler registration, lifecycle (Stop), and transport config remain on concrete types
- Reuse existing `dispatch.DispatchRequest` struct (Job, RetryConfig, HandlerRef, MaxConcurrent) — WS adapter translates to HintMessage internally
- Interface lives in `internal/dispatch` package alongside existing Dispatcher struct

### Queue depth coupling
- Inject `QueueDepthTracker` into the in-process Dispatcher; call `Dec()` in handleSuccess/handleDeadLetter
- Consolidate all queue depth tracking through QueueDepthTracker as single source of truth — remove direct `observability.QueueDepth.WithLabelValues().Dec()` and `.Inc()` calls from Dispatcher and Materializer
- QueueDepthTracker already updates the Prometheus gauge in its Inc/Dec methods, so consolidation eliminates double-tracking risk
- WebSocket path also tracks queue depth through QueueDepthTracker: Inc on hint dispatch, Dec on result received

### Migration scope
- Migrate RecoveryScanner to accept the Dispatcher interface instead of `*Dispatcher`
- Remove Materializer's pre-Phase-7 legacy direct dispatch path (dead code since Phase 7 time wheel is complete)
- Create `WSDispatcher` adapter struct that implements Dispatcher interface by converting DispatchRequest to HintMessage and calling ExecutorHub.DispatchHint() — hub internals stay unchanged
- DispatchQueue consumer migrated to use unified Dispatcher interface — swapping transport becomes a wiring change
- Migrate all callers to satisfy success criterion 3: "callers dispatch through the unified interface without knowing which transport is used"

### Claude's Discretion
- Exact WSDispatcher adapter implementation details
- How to handle WS-specific errors (ErrNoExecutorAvailable, ErrExecutorOverloaded) through the unified error return
- Test structure and organization for the new interface
- Whether to add a composite/fallback dispatcher (in-process + WS) or keep it as a single configured choice

</decisions>

<specifics>
## Specific Ideas

No specific requirements — standard Go interface abstraction patterns apply.

</specifics>

<code_context>
## Existing Code Insights

### Reusable Assets
- `dispatch.DispatchRequest` struct: Already contains all fields needed for both paths (Job, RetryConfig, HandlerRef, MaxConcurrent)
- `dispatch.Handler` interface: Existing pattern for handler abstraction in the dispatch package
- `backpressure.QueueDepthTracker`: Has Inc/Dec/Get/Global/Reset methods with built-in Prometheus gauge sync
- `wsconn.HintMessage`: WS dispatch payload — WSDispatcher adapter maps DispatchRequest fields to this

### Established Patterns
- Interface-based dependency injection throughout codebase (JobStore, RunStore, TxBeginner, CompletionHook, ResultHandler)
- Concrete types own lifecycle (NewX, Stop/Close); interfaces expose capabilities
- Hub uses channel-based single-goroutine pattern for thread safety

### Integration Points
- `RecoveryScanner` constructor takes `*Dispatcher` — change to `Dispatcher` interface
- `Materializer` has `dispatcher` field with legacy direct dispatch path to remove
- `WheelManager` uses `DispatchQueue` whose consumer needs to call Dispatcher interface
- `observability.QueueDepth` Prometheus gauge — currently updated both by QueueDepthTracker and directly by Dispatcher (needs consolidation)

</code_context>

<deferred>
## Deferred Ideas

None — discussion stayed within phase scope

</deferred>

---

*Phase: 16-dispatch-unification*
*Context gathered: 2026-03-02*
