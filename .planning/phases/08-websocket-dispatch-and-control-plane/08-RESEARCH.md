# Phase 8: WebSocket Dispatch and Control Plane - Research

**Researched:** 2026-02-25
**Domain:** WebSocket-based job dispatch, executor registry, and operator control plane
**Confidence:** HIGH

## Summary

Phase 8 replaces the current in-process dispatch path (wheel -> dispatch queue -> goroutine) with a WebSocket-based push-hint model where remote executors receive minimal dispatch hints over persistent connections and report results back. The scheduler owns all DB interaction; executors are stateless WebSocket clients. A control plane layered on top allows operators to pause/resume schedules and drain executors via REST-to-WebSocket command translation.

The codebase is well-prepared for this phase. The existing `DispatchQueue` channel already decouples the wheel tick loop from dispatch consumers -- the key change is replacing the goroutine-based drain loop in `main.go` with a WebSocket-aware dispatcher that routes hints to connected executors. The `gorilla/websocket v1.5.3` library (already decided in STACK.md) provides the transport. No new external dependencies are needed beyond gorilla/websocket.

**Primary recommendation:** Build a server-side `ExecutorHub` (connection registry + message router) and a client-side `ExecutorClient` (reconnecting WS client), using gorilla/websocket's canonical read-pump/write-pump pattern. The control plane is a thin REST API that translates operator commands into WebSocket pushes with idempotent delivery semantics.

<user_constraints>
## User Constraints (from CONTEXT.md)

### Locked Decisions
- **Dispatch strategy:** Least-loaded routing; scheduler tracks in-flight hint count per executor, dispatches to the one with fewest
- **Hint payload:** Minimal -- job ID + schedule ID + execution timestamp; executor calls back for full job details if needed
- **Ack required:** Executor must ack each received hint within a timeout; if no ack, scheduler reassigns to another executor
- **Concurrent execution:** Each executor has a configurable concurrency limit; scheduler respects this for least-loaded calculation
- **Token-based auth:** In WebSocket upgrade request headers (pre-shared token or JWT)
- **Persistent executor ID:** Each executor has a configured name/ID that survives restarts; reconnections are recognized as the same executor
- **Capability tags:** Executors declare tags on connect for targeted dispatch routing (e.g., 'gpu', 'region-us')
- **Post-connect Register message:** After WS connect, executor sends Register with its ID, tags, and concurrency limit; scheduler acks with session info
- **CLI wrapping HTTP API:** Operators use a CLI tool that calls REST endpoints on the scheduler; scheduler translates to WebSocket pushes
- **Drain supports both targeted and fleet-wide:** `--executor=<id>` and `--all` -- stops new work, lets in-flight complete
- **Pause/resume at both schedule and system level:** `--schedule=<id>` and `--all` -- surgical or fleet-wide control
- **Sync ack + async status:** HTTP response immediately confirms command accepted (with command_id); operator can poll for completion status
- **All control commands carry command_id, version, and TTL** for idempotent delivery
- **Heartbeat-based liveness:** Ping/pong every 15s, 3 consecutive misses (45s) = connection dead
- **Grace period for in-flight hints:** On disconnect, hold in-flight hints for 30s; if executor reconnects within grace, it resumes; if grace expires, reassign to another executor
- **Session resume on reconnect:** Executor re-registers with persistent ID, scheduler restores in-flight hints, executor reports results for work completed while disconnected
- **Exponential backoff with jitter for reconnect:** Start at 1s, double each attempt, cap at 30s, add random jitter to prevent thundering herd

### Claude's Discretion
- WebSocket library/framework choice (gorilla/websocket v1.5.3 is the project standard per STACK.md)
- Message serialization format (JSON, protobuf, etc.)
- Internal data structures for executor registry and in-flight tracking
- Exact heartbeat implementation details
- HTTP API route design for control endpoints

### Deferred Ideas (OUT OF SCOPE)
None -- discussion stayed within phase scope
</user_constraints>

<phase_requirements>
## Phase Requirements

| ID | Description | Research Support |
|----|-------------|-----------------|
| WSKT-01 | Executors establish persistent WebSocket connections to scheduler with authentication | gorilla/websocket Upgrader + Dialer with auth headers; read-pump/write-pump pattern; Register message protocol |
| WSKT-02 | Scheduler pushes job dispatch messages to connected executors (executors are stateless, never touch DB) | ExecutorHub least-loaded routing; minimal hint payload (job_id, schedule_id, timestamp); write-pump channel dispatch |
| WSKT-03 | Executors report job results (success/failure) back to scheduler via WebSocket | Result message type in read-pump; scheduler processes results and updates DB state |
| WSKT-04 | Executors handle reconnection on drop; scheduler reassigns jobs only after executor reconnects | Exponential backoff with jitter; 30s grace period; session resume via persistent executor ID |
| CTRL-01 | Operator can pause and resume schedules via commands pushed over WebSocket | REST API -> CommandService -> ExecutorHub broadcast; schedule state transitions via existing domain model |
| CTRL-02 | Operator can drain an executor (stop new work, complete in-flight) via command | Drain command with targeted/fleet-wide scope; executor enters draining state, stops accepting hints |
| CTRL-03 | All control plane commands carry command_id, version, and TTL for idempotent delivery | ControlCommand envelope with ULID command_id, monotonic version, TTL duration; dedup map on executor side |
</phase_requirements>

## Standard Stack

### Core
| Library | Version | Purpose | Why Standard |
|---------|---------|---------|--------------|
| gorilla/websocket | v1.5.3 | WebSocket transport for scheduler-executor connections | Battle-tested (K8s, Grafana, ArgoCD); unarchived with active maintenance; chi-compatible upgrade handler; matches project's serialized write-pump pattern |
| encoding/json (stdlib) | Go 1.25 | Message serialization | JSON is human-readable for debugging; protobuf overhead not justified for small hint payloads; matches existing codebase patterns |

### Supporting
| Library | Version | Purpose | When to Use |
|---------|---------|---------|-------------|
| go-chi/chi/v5 | v5.2.5 (existing) | HTTP routing for control plane REST endpoints | Control plane REST API and WebSocket upgrade endpoint registration |
| prometheus/client_golang | v1.21.1 (existing) | WebSocket connection count and dispatch metrics | te_websocket_connections gauge already defined; add new counters for hints dispatched, acks received, reconnections |
| log/slog (stdlib) | Go 1.25 (existing) | Structured logging with correlation fields | All WebSocket operations logged with executor_id, command_id correlation |
| oklog/ulid/v2 | v2.1.1 (existing) | command_id generation for control plane commands | Unique, sortable IDs for idempotent command delivery |

### Alternatives Considered
| Instead of | Could Use | Tradeoff |
|------------|-----------|----------|
| gorilla/websocket | coder/websocket v1.8+ | coder/websocket has native context.Context and concurrent write safety, but gorilla is already the project standard per STACK.md; write-pump serialization makes concurrent write safety unnecessary |
| gorilla/websocket | gobwas/ws | Too low-level (manual frame handling); only justified at 100k+ connections per node which is beyond tick-engine's scale |
| JSON messages | protobuf | Protobuf adds schema compilation step and binary debugging complexity; hint payloads are ~100 bytes; JSON performance is sufficient |
| Custom backoff | cenkalti/backoff/v4 | Well-maintained library, but backoff logic is ~20 lines of code; avoids a new dependency for trivial implementation |

### Installation
```bash
go get github.com/gorilla/websocket@v1.5.3
```

## Architecture Patterns

### Recommended Project Structure
```
internal/
├── wsconn/                  # WebSocket connection management
│   ├── hub.go               # ExecutorHub: registry, routing, broadcast
│   ├── executor_conn.go     # Per-executor connection wrapper with read/write pumps
│   ├── messages.go          # Message types: Hint, Register, Ack, Result, Command, Heartbeat
│   ├── auth.go              # Token validation for WebSocket upgrade
│   ├── hub_test.go          # Unit tests for hub routing, registration, deregistration
│   ├── executor_conn_test.go # Unit tests for pump lifecycle, heartbeat, reconnect handling
│   └── messages_test.go     # Serialization round-trip tests
├── wsexecutor/              # Client-side executor WebSocket client
│   ├── client.go            # ExecutorClient: reconnecting WS client with backoff
│   ├── client_test.go       # Unit tests for reconnect, backoff, message handling
│   └── handler.go           # Hint handler interface (executor-side job execution)
├── control/                 # Control plane
│   ├── service.go           # CommandService: validate, persist, dispatch commands
│   ├── handler.go           # HTTP handler for REST control endpoints
│   ├── handler_test.go      # HTTP handler tests
│   └── service_test.go      # Command processing tests
```

### Pattern 1: Read-Pump / Write-Pump (gorilla canonical pattern)
**What:** Each WebSocket connection has exactly two goroutines: one reading, one writing. The write pump reads from a buffered channel and serializes writes. The read pump processes incoming messages and dispatches to handlers.
**When to use:** Always -- this is the required concurrency model for gorilla/websocket.
**Why:** gorilla/websocket supports one concurrent reader and one concurrent writer. The channel-based write pump serializes all writes from multiple producers (hint dispatch, heartbeat pings, control commands) through a single goroutine.

```go
// Source: gorilla/websocket canonical chat example + tick-engine adaptation
type ExecutorConn struct {
    hub        *ExecutorHub
    ws         *websocket.Conn
    executorID string
    tags       []string
    maxConc    int
    inflight   int          // tracked by hub for least-loaded routing
    sendCh     chan []byte   // buffered channel for outbound messages
    closeCh    chan struct{}
}

// writePump: one goroutine per connection, reads from sendCh
func (ec *ExecutorConn) writePump() {
    ticker := time.NewTicker(15 * time.Second) // ping interval per CONTEXT.md
    defer func() {
        ticker.Stop()
        ec.ws.Close()
    }()
    for {
        select {
        case msg, ok := <-ec.sendCh:
            ec.ws.SetWriteDeadline(time.Now().Add(10 * time.Second))
            if !ok {
                ec.ws.WriteMessage(websocket.CloseMessage, []byte{})
                return
            }
            if err := ec.ws.WriteMessage(websocket.TextMessage, msg); err != nil {
                return
            }
        case <-ticker.C:
            ec.ws.SetWriteDeadline(time.Now().Add(10 * time.Second))
            if err := ec.ws.WriteMessage(websocket.PingMessage, nil); err != nil {
                return
            }
        case <-ec.closeCh:
            return
        }
    }
}

// readPump: one goroutine per connection, dispatches to hub
func (ec *ExecutorConn) readPump() {
    defer func() {
        ec.hub.unregister <- ec
        ec.ws.Close()
    }()
    ec.ws.SetReadLimit(maxMessageSize)
    ec.ws.SetReadDeadline(time.Now().Add(45 * time.Second)) // 3x ping = pong timeout
    ec.ws.SetPongHandler(func(string) error {
        ec.ws.SetReadDeadline(time.Now().Add(45 * time.Second))
        return nil
    })
    for {
        _, message, err := ec.ws.ReadMessage()
        if err != nil {
            return
        }
        ec.hub.processMessage(ec, message)
    }
}
```

### Pattern 2: Hub Pattern (Executor Registry)
**What:** A central hub goroutine manages executor registration, deregistration, and message routing via channels. Thread-safe without explicit locks because all state mutations happen in a single goroutine's select loop.
**When to use:** For the server-side ExecutorHub that manages all connected executors.

```go
type ExecutorHub struct {
    executors  map[string]*ExecutorConn  // executorID -> conn
    register   chan *ExecutorConn
    unregister chan *ExecutorConn
    inflight   map[string]map[string]time.Time // executorID -> {hintID -> sentAt}
    grace      map[string]*graceState          // executorID -> grace period tracker
}

func (h *ExecutorHub) run() {
    for {
        select {
        case conn := <-h.register:
            // Check for session resume (executor reconnecting within grace period)
            if gs, ok := h.grace[conn.executorID]; ok {
                // Restore in-flight hints, cancel grace timer
                conn.inflight = gs.inflight
                delete(h.grace, conn.executorID)
            }
            h.executors[conn.executorID] = conn
            observability.WebSocketConnections.Inc()
        case conn := <-h.unregister:
            if _, ok := h.executors[conn.executorID]; ok {
                // Start grace period (30s per CONTEXT.md)
                h.startGracePeriod(conn.executorID)
                delete(h.executors, conn.executorID)
                close(conn.sendCh)
                observability.WebSocketConnections.Dec()
            }
        }
    }
}
```

### Pattern 3: Least-Loaded Routing
**What:** When dispatching a hint, select the executor with the lowest `inflight` count that has matching capability tags. The `inflight` count is incremented on hint send and decremented on ack/result.
**When to use:** For every hint dispatch decision.

```go
func (h *ExecutorHub) routeHint(hint *HintMessage) (*ExecutorConn, error) {
    var best *ExecutorConn
    bestLoad := int(^uint(0) >> 1) // max int
    for _, conn := range h.executors {
        if conn.isDraining {
            continue
        }
        if !conn.matchesTags(hint.Tags) {
            continue
        }
        load := conn.inflight
        if load < conn.maxConc && load < bestLoad {
            best = conn
            bestLoad = load
        }
    }
    if best == nil {
        return nil, ErrNoExecutorAvailable
    }
    return best, nil
}
```

### Pattern 4: Command Envelope with Idempotent Delivery
**What:** Every control command is wrapped in an envelope with `command_id` (ULID), `version` (monotonic), and `TTL` (duration). Executors track seen command_ids to deduplicate.
**When to use:** All control plane commands.

```go
type ControlCommand struct {
    CommandID  string          `json:"command_id"`  // ULID
    Version    int64           `json:"version"`     // monotonic per command type
    TTL        time.Duration   `json:"ttl"`         // expiry window
    Action     string          `json:"action"`      // pause, resume, drain
    TargetType string          `json:"target_type"` // schedule, executor, system
    TargetID   string          `json:"target_id"`   // schedule ID, executor ID, or "all"
    IssuedAt   time.Time       `json:"issued_at"`
    Params     json.RawMessage `json:"params,omitempty"`
}
```

### Pattern 5: Grace Period with Timer-Based Reassignment
**What:** When an executor disconnects, start a 30-second timer. If the executor reconnects (same persistent ID) within the grace window, restore in-flight hints. If the timer fires, reassign all in-flight hints to other executors.
**When to use:** Every executor disconnection event.

### Anti-Patterns to Avoid
- **Synchronous hint dispatch:** Never block the DispatchQueue drain loop waiting for executor ack. Hints are fire-and-forget from the queue consumer's perspective; ack tracking is asynchronous in the hub.
- **Fat WebSocket messages:** Hints carry only job_id + schedule_id + timestamp. Never send full job payload over WebSocket -- the executor fetches details via a callback if needed.
- **Global mutex on executor map:** Use the hub pattern (single goroutine + channels) instead of RWMutex on the executor registry. The hub goroutine is the single writer; all mutations flow through channels.
- **Blocking write pump on slow executor:** If an executor's sendCh is full (buffered channel), the hint dispatch should log a warning and potentially mark the executor as overloaded rather than blocking. Use a non-blocking send with select/default.
- **Executor touching DB directly:** Executors are pure WebSocket clients. They receive hints, execute work, and report results back over WebSocket. The scheduler handles all DB state transitions.

## Don't Hand-Roll

| Problem | Don't Build | Use Instead | Why |
|---------|-------------|-------------|-----|
| WebSocket transport | Raw TCP framing | gorilla/websocket | RFC 6455 compliance, ping/pong, close handshake, compression support |
| HTTP upgrade | Manual upgrade header parsing | gorilla/websocket Upgrader | Handles subprotocol negotiation, origin checking, response headers |
| JSON serialization | Custom binary protocol | encoding/json | Debugging visibility, matches existing codebase, adequate performance for hint-sized messages |
| Unique command IDs | UUID or timestamp-based | oklog/ulid/v2 (existing) | Sortable, no coordination needed, already used throughout codebase |

**Key insight:** The WebSocket layer is a thin transport -- the complexity is in the routing, grace period, and state management logic, not in the wire protocol. Let gorilla handle the RFC 6455 complexity.

## Common Pitfalls

### Pitfall 1: Write Pump Starvation
**What goes wrong:** If the sendCh buffer fills up because the executor is slow to read, new hint sends block and create backpressure up to the DispatchQueue drain loop, stalling all dispatch.
**Why it happens:** Unbounded producers (wheel tick fires many hints) vs. bounded consumer (slow network, executor processing).
**How to avoid:** Use a non-blocking send to sendCh. If the channel is full, log a warning, mark the executor as overloaded (exclude from least-loaded routing), and leave the job in queued state for recovery scanner pickup.
**Warning signs:** Growing sendCh length, increasing dispatch latency, executor connection timeouts.

### Pitfall 2: Thundering Herd on Reconnect
**What goes wrong:** When multiple executors disconnect simultaneously (e.g., network partition), all reconnect at the same time, overwhelming the scheduler with Register messages and initial state sync.
**Why it happens:** Fixed backoff intervals without jitter.
**How to avoid:** Exponential backoff with random jitter is specified in CONTEXT.md (start 1s, double, cap 30s, add jitter). Ensure jitter is a random fraction of the current backoff, not a fixed offset.
**Warning signs:** Burst of connection upgrades visible in te_websocket_connections gauge; scheduler CPU spike.

### Pitfall 3: Grace Period Race Condition
**What goes wrong:** Executor reconnects at T=29s (just before grace expires at T=30s). The grace timer fires concurrently with the reconnect handler, potentially both restoring and reassigning the same hints.
**Why it happens:** Timer expiry and reconnect registration happening in different goroutines without synchronization.
**How to avoid:** Both grace timer expiry and reconnect registration MUST flow through the hub's channel-based run loop. The hub goroutine is the single writer, so there is no race: whichever event arrives first at the select wins.
**Warning signs:** Duplicate hint dispatches for the same job; "hint already acked" errors.

### Pitfall 4: Stale Executor State After Scheduler Restart
**What goes wrong:** Scheduler restarts; executors reconnect and resume, but the scheduler has no memory of previous in-flight hints. Hints are neither acked nor reassigned.
**Why it happens:** In-flight hint tracking is in-memory only.
**How to avoid:** On scheduler restart, the recovery scanner (already exists) will find jobs stuck in `queued` or `running` state and handle them. The 30s grace period is a node-level concept; scheduler restart is handled by the existing recovery path. Executors that reconnect after scheduler restart simply re-register as new connections.
**Warning signs:** Jobs stuck in `running` state without heartbeat updates after scheduler restart.

### Pitfall 5: Missing Pong Handler Reset
**What goes wrong:** Read deadline is set at connection start but never reset. After 45 seconds, the read pump closes the connection even though pongs are being received.
**Why it happens:** Forgetting to reset the read deadline in the pong handler.
**How to avoid:** Always set `SetPongHandler` to reset the read deadline: `conn.SetReadDeadline(time.Now().Add(pongWait))`. This is the canonical gorilla pattern.
**Warning signs:** Connections dropping exactly at the pong timeout interval despite active traffic.

### Pitfall 6: Control Command Replay After TTL
**What goes wrong:** A stale "drain" command is replayed after the TTL expires, draining an executor that should be active.
**Why it happens:** Command dedup map not checking TTL expiry.
**How to avoid:** On receiving a command, check `IssuedAt + TTL > now()`. If expired, drop with a warning log. The executor-side dedup map should also be periodically cleaned of entries older than max TTL.
**Warning signs:** Unexpected executor drains; operators seeing commands execute long after submission.

## Code Examples

### WebSocket Upgrade Handler (Server-Side)
```go
// Source: gorilla/websocket Upgrader pattern + tick-engine auth
var upgrader = websocket.Upgrader{
    ReadBufferSize:  4096,
    WriteBufferSize: 4096,
    CheckOrigin:     func(r *http.Request) bool { return true }, // Auth via token
}

func (h *ExecutorHub) HandleUpgrade(w http.ResponseWriter, r *http.Request) {
    // Validate auth token from header
    token := r.Header.Get("Authorization")
    if !h.auth.ValidateToken(token) {
        http.Error(w, "unauthorized", http.StatusUnauthorized)
        return
    }

    ws, err := upgrader.Upgrade(w, r, nil)
    if err != nil {
        slog.Error("websocket upgrade failed", "error", err)
        return
    }

    conn := &ExecutorConn{
        hub:     h,
        ws:      ws,
        sendCh:  make(chan []byte, 256),
        closeCh: make(chan struct{}),
    }

    // Wait for Register message (first message must be Register)
    // readPump will handle this and call hub.register
    go conn.writePump()
    go conn.readPump()
}
```

### Executor Client with Reconnect (Client-Side)
```go
// Source: gorilla/websocket Dialer + exponential backoff pattern from CONTEXT.md
type ExecutorClient struct {
    serverURL  string
    executorID string
    tags       []string
    maxConc    int
    authToken  string
    dialer     websocket.Dialer
    handler    HintHandler
    logger     *slog.Logger
}

func (c *ExecutorClient) connectWithBackoff(ctx context.Context) (*websocket.Conn, error) {
    backoff := 1 * time.Second
    maxBackoff := 30 * time.Second

    for {
        header := http.Header{}
        header.Set("Authorization", "Bearer "+c.authToken)

        conn, _, err := c.dialer.DialContext(ctx, c.serverURL, header)
        if err == nil {
            return conn, nil
        }

        c.logger.Warn("connection failed, retrying",
            "error", err,
            "backoff", backoff,
        )

        // Add jitter: random fraction [0, backoff/2)
        jitter := time.Duration(rand.Int64N(int64(backoff / 2)))
        select {
        case <-ctx.Done():
            return nil, ctx.Err()
        case <-time.After(backoff + jitter):
        }

        backoff *= 2
        if backoff > maxBackoff {
            backoff = maxBackoff
        }
    }
}
```

### Hint Message Protocol
```go
// Message envelope for all WebSocket messages
type WSMessage struct {
    Type    string          `json:"type"`    // register, register_ack, hint, hint_ack, result, command, command_ack, heartbeat
    Payload json.RawMessage `json:"payload"`
}

// Executor -> Scheduler: first message after connect
type RegisterMessage struct {
    ExecutorID    string   `json:"executor_id"`
    Tags          []string `json:"tags"`
    MaxConcurrent int      `json:"max_concurrent"`
}

// Scheduler -> Executor: ack registration with session info
type RegisterAckMessage struct {
    SessionID     string   `json:"session_id"`
    InFlightHints []string `json:"inflight_hints,omitempty"` // restored hints on reconnect
}

// Scheduler -> Executor: job dispatch hint
type HintMessage struct {
    HintID       string    `json:"hint_id"`       // unique per dispatch attempt
    JobID        string    `json:"job_id"`
    ScheduleID   string    `json:"schedule_id"`
    ScheduledTime string   `json:"scheduled_time"` // RFC3339
}

// Executor -> Scheduler: hint acknowledgment
type HintAckMessage struct {
    HintID string `json:"hint_id"`
    Status string `json:"status"` // accepted, rejected (at capacity)
}

// Executor -> Scheduler: job result
type ResultMessage struct {
    JobID      string  `json:"job_id"`
    ScheduleID string  `json:"schedule_id"`
    Status     string  `json:"status"`      // succeeded, failed
    Error      *string `json:"error,omitempty"`
    Code       *string `json:"result_code,omitempty"`
    DurationMs int64   `json:"duration_ms"`
}
```

### Control Plane REST Endpoint
```go
// POST /v1/control/commands
func (h *ControlHandler) CreateCommand(w http.ResponseWriter, r *http.Request) {
    var req CreateCommandRequest
    if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
        response.WriteProblem(w, response.BadRequest("invalid request body"))
        return
    }

    cmd := &ControlCommand{
        CommandID:  domain.NewID().String(),
        Version:    req.Version,
        TTL:        req.TTL,
        Action:     req.Action,
        TargetType: req.TargetType,
        TargetID:   req.TargetID,
        IssuedAt:   time.Now().UTC(),
        Params:     req.Params,
    }

    // Persist command for audit and status tracking
    if err := h.service.Accept(r.Context(), cmd); err != nil {
        response.WriteProblem(w, response.InternalError("failed to accept command"))
        return
    }

    // Dispatch via WebSocket (async)
    h.hub.DispatchCommand(cmd)

    // Sync response: command accepted
    response.WriteJSON(w, http.StatusAccepted, map[string]string{
        "command_id": cmd.CommandID,
        "status":     "accepted",
    })
}
```

## Integration with Existing Codebase

### DispatchQueue -> ExecutorHub Bridge
The existing `DispatchQueue` (channel-based, in `scheduler/dispatchqueue.go`) feeds the new WebSocket dispatch path. The current drain goroutine in `main.go`:

```go
// CURRENT (Phase 7): direct in-process dispatch
go func() {
    for item := range dispatchQueue.Chan() {
        dispatcher.Dispatch(ctx, dispatch.DispatchRequest{...})
    }
}()
```

Becomes:

```go
// NEW (Phase 8): route through ExecutorHub
go func() {
    for item := range dispatchQueue.Chan() {
        hint := wsconn.HintFromDispatchItem(item)
        if err := executorHub.DispatchHint(hint); err != nil {
            // No executor available: fall back to in-process or leave queued
            logger.Warn("no executor for hint, leaving queued", "job_id", item.Job.ID)
        }
    }
}()
```

### Result Processing Flow
When an executor reports a result back over WebSocket, the hub processes it by updating DB state through the existing job/run stores:

```
Executor -> WSMessage{type:"result"} -> readPump -> hub.processMessage()
  -> hub calls jobStore.CompleteJob() or jobStore.FailJob() in transaction
  -> decrements inflight count for executor
  -> updates metrics
```

This reuses the existing `JobStore` and `RunStore` interfaces from `internal/dispatch/dispatcher.go`. The WebSocket layer does NOT need its own DB access patterns -- it delegates to the same stores the Dispatcher uses.

### Config Integration
New config section for WebSocket and control plane:

```toml
[websocket]
addr = ":8081"                    # Separate port for WS connections (or same as API)
read_buffer_size = 4096
write_buffer_size = 4096
send_channel_size = 256
ping_interval = "15s"
pong_timeout = "45s"
hint_ack_timeout = "10s"
grace_period = "30s"
max_message_size = 65536
auth_token = ""                   # Pre-shared token (or JWT validation config)

[control]
command_ttl_default = "5m"
```

### Shutdown Order Update
The shutdown sequence in `main.go` needs updating. WebSocket connections must drain before the dispatcher stops:

```
Current:  HTTP -> Ops -> Materializer -> WheelManager -> Dispatcher -> Recovery -> Lease -> Raft -> Pools
Phase 8:  HTTP -> Ops -> Materializer -> WheelManager -> ExecutorHub -> Dispatcher -> Recovery -> Lease -> Raft -> Pools
                                                         ^^^^^^^^^^^^
                                                         NEW: close all WS connections,
                                                         wait for in-flight acks
```

### Metrics Integration
Existing `te_websocket_connections` gauge (already defined in `observability/metrics.go`) will be updated by the hub on connect/disconnect. Additional metrics needed:

```go
// New metrics for Phase 8 (added to observability/metrics.go)
var (
    HintsDispatched = prometheus.NewCounterVec(prometheus.CounterOpts{
        Name: "te_hints_dispatched_total",
        Help: "Total hints dispatched to executors",
    }, []string{"tenant_id"})

    HintsAcked = prometheus.NewCounterVec(prometheus.CounterOpts{
        Name: "te_hints_acked_total",
        Help: "Total hint acks received from executors",
    }, []string{"tenant_id", "status"}) // status: accepted, rejected

    ExecutorReconnections = prometheus.NewCounter(prometheus.CounterOpts{
        Name: "te_executor_reconnections_total",
        Help: "Total executor reconnection events",
    })

    ControlCommandsIssued = prometheus.NewCounterVec(prometheus.CounterOpts{
        Name: "te_control_commands_total",
        Help: "Total control commands issued",
    }, []string{"action"}) // action: pause, resume, drain

    GracePeriodExpirations = prometheus.NewCounter(prometheus.CounterOpts{
        Name: "te_grace_period_expirations_total",
        Help: "Total grace period expirations (executor did not reconnect)",
    })
)
```

**Note:** New label values (`status`, `action`) must be added to `AllowedLabels` in `observability/metrics.go` -- the label allowlist is enforced at registration time.

## State of the Art

| Old Approach | Current Approach | When Changed | Impact |
|--------------|------------------|--------------|--------|
| gorilla/websocket archived | gorilla/websocket unarchived, new maintainers | Mid-2024 | v1.5.3 is stable, actively maintained; the "archived" concern from 2023 is resolved |
| Polling-based dispatch (DB scan every tick) | Push-hint via WebSocket | This phase | Reduces DB load; enables real-time dispatch; prerequisite for backpressure |
| In-process handler execution only | Hybrid: in-process + remote executor via WS | This phase | Enables distributed executor fleet; scheduler remains stateful, executors are stateless |

**Deprecated/outdated:**
- `golang.org/x/net/websocket` -- explicitly deprecated; do not use
- `gobwas/ws` -- too low-level for this use case; only justified at extreme scale

## Open Questions

1. **WebSocket port: same or separate from HTTP API?**
   - What we know: The upgrade handler can live on the same chi router (same port as API), or on a separate listener. Separate port simplifies firewall rules (executors only need WS port, operators only need API port).
   - What's unclear: Whether to use the existing `:8080` server or a new `:8081` listener.
   - Recommendation: Use a separate listener for WebSocket connections. This allows independent scaling and firewall rules. The upgrade handler does NOT go through the chi middleware stack (no tenant auth, no rate limiting, no content-type enforcement -- it has its own token auth).

2. **Hint ack timeout and reassignment strategy**
   - What we know: CONTEXT.md says "ack required within a timeout; if no ack, scheduler reassigns to another executor."
   - What's unclear: The exact timeout value and whether reassignment is immediate or after a retry.
   - Recommendation: 10-second ack timeout (configurable). On timeout, increment inflight count on the timed-out executor (pessimistic), select next least-loaded executor, re-dispatch. After 3 failed ack attempts for the same hint, leave job in queued state for recovery scanner.

3. **Command persistence: in-memory or DB?**
   - What we know: CONTEXT.md says "sync ack + async status" and "operator can poll for completion status." Polling implies persistence.
   - What's unclear: Whether a simple in-memory map suffices or if commands need DB persistence for durability across scheduler restarts.
   - Recommendation: Start with in-memory command tracking (map[commandID]*CommandStatus). If operator needs history across restarts, add a `control_commands` table in a later iteration. The requirement says "poll for completion status" which can be served from memory within the same scheduler lifetime.

## Validation Architecture

### Test Framework
| Property | Value |
|----------|-------|
| Framework | Go testing (stdlib) |
| Config file | None -- Go convention |
| Quick run command | `go test ./internal/wsconn/... ./internal/control/... -count=1 -timeout 30s` |
| Full suite command | `go test ./... -count=1 -timeout 120s` |
| Estimated runtime | ~15 seconds (full suite) |

### Phase Requirements -> Test Map
| Req ID | Behavior | Test Type | Automated Command | File Exists? |
|--------|----------|-----------|-------------------|-------------|
| WSKT-01 | Executor connects via WS with auth token, sends Register, receives RegisterAck | integration | `go test ./internal/wsconn/... -run TestExecutorRegistration -count=1` | No -- Wave 0 gap |
| WSKT-02 | Hub routes hints to least-loaded executor; executor receives hint | unit | `go test ./internal/wsconn/... -run TestLeastLoadedRouting -count=1` | No -- Wave 0 gap |
| WSKT-03 | Executor sends Result message; scheduler updates DB state | integration | `go test ./internal/wsconn/... -run TestResultProcessing -count=1` | No -- Wave 0 gap |
| WSKT-04 | Connection drops; executor reconnects within grace; in-flight hints restored | integration | `go test ./internal/wsconn/... -run TestReconnectGracePeriod -count=1` | No -- Wave 0 gap |
| CTRL-01 | POST /v1/control/commands with action=pause; schedule state transitions | integration | `go test ./internal/control/... -run TestPauseResumeCommand -count=1` | No -- Wave 0 gap |
| CTRL-02 | POST /v1/control/commands with action=drain; executor stops accepting hints | integration | `go test ./internal/control/... -run TestDrainCommand -count=1` | No -- Wave 0 gap |
| CTRL-03 | Command envelope has command_id, version, TTL; duplicate command is idempotent | unit | `go test ./internal/control/... -run TestCommandIdempotency -count=1` | No -- Wave 0 gap |

### Nyquist Sampling Rate
- **Minimum sample interval:** After every committed task -> run: `go test ./internal/wsconn/... ./internal/control/... -count=1 -timeout 30s`
- **Full suite trigger:** Before merging final task of any plan wave
- **Phase-complete gate:** Full suite green before `/gsd:verify-work` runs
- **Estimated feedback latency per task:** ~10 seconds

### Wave 0 Gaps (must be created before implementation)
- [ ] `internal/wsconn/hub_test.go` -- covers WSKT-01, WSKT-02, WSKT-04 (hub-side)
- [ ] `internal/wsconn/executor_conn_test.go` -- covers WSKT-01, WSKT-03, WSKT-04 (connection-side)
- [ ] `internal/wsconn/messages_test.go` -- covers message serialization
- [ ] `internal/control/handler_test.go` -- covers CTRL-01, CTRL-02, CTRL-03
- [ ] `internal/control/service_test.go` -- covers command processing logic

### Testing Strategy Notes
- **httptest + gorilla/websocket for integration tests:** Use `httptest.NewServer` to create a test HTTP server, then connect with `websocket.DefaultDialer.Dial()`. This tests the full upgrade path without requiring a real network.
- **Channel-based synchronization in tests:** Use channels to wait for async events (registration, hint delivery, grace period expiry) rather than `time.Sleep`. Example: hub emits events on a test channel.
- **Mock stores:** Reuse the mock pattern from existing tests (e.g., `mockPartitionOwner` in `scheduler/materializer_test.go`). Create `mockJobStore` and `mockRunStore` for result processing tests.

## Sources

### Primary (HIGH confidence)
- [gorilla/websocket pkg.go.dev](https://pkg.go.dev/github.com/gorilla/websocket) -- Full API reference: Upgrader, Conn, Dialer, concurrency model, message types
- [gorilla/websocket GitHub v1.5.3](https://github.com/gorilla/websocket/tree/v1.5.3) -- Source code, examples, chat example with canonical read/write pump pattern
- [gorilla/websocket chat example](https://github.com/gorilla/websocket/blob/main/examples/chat/README.md) -- Hub pattern, client lifecycle, ping/pong implementation
- Existing codebase: `internal/dispatch/dispatcher.go`, `internal/scheduler/wheelmanager.go`, `internal/scheduler/dispatchqueue.go`, `internal/observability/metrics.go`, `cmd/tick-engine/main.go`

### Secondary (MEDIUM confidence)
- [Leapcell: Scalable Go WebSocket Service](https://leapcell.io/blog/building-a-scalable-go-websocket-service-for-thousands-of-concurrent-connections) -- Hub pattern best practices, buffer sizing
- [OneUpTime: Go WebSocket Gorilla](https://oneuptime.com/blog/post/2026-02-01-go-websocket-gorilla/view) -- 2026 implementation guide
- [iamraghuveer: Designing Idempotent APIs](https://www.iamraghuveer.com/posts/designing-idempotent-apis-distributed-systems/) -- Idempotency patterns for control commands
- [DEV: Retry Strategies Compared](https://dev.to/rafael_panisset/retry-strategies-compared-constant-vs-exponential-backoff-vs-jitter-in-go-with-simulation-1mce) -- Backoff with jitter algorithms

### Tertiary (LOW confidence)
- None -- all findings verified with primary or secondary sources.

## Metadata

**Confidence breakdown:**
- Standard stack: HIGH -- gorilla/websocket v1.5.3 is already decided in STACK.md; API verified via pkg.go.dev
- Architecture: HIGH -- read/write pump and hub patterns are canonical gorilla patterns; integration points mapped to existing codebase
- Pitfalls: HIGH -- pitfalls derived from gorilla documentation (concurrency model) and distributed systems first principles (grace period races, thundering herd)

**Research date:** 2026-02-25
**Valid until:** 2026-03-25 (gorilla/websocket is stable; patterns are well-established)
