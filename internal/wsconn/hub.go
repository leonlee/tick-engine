package wsconn

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/tickengine/tick-engine/internal/domain"
	"github.com/tickengine/tick-engine/internal/observability"
)

// Exported errors returned by hub operations.
var (
	ErrNoExecutorAvailable = errors.New("no executor available for hint")
	ErrExecutorOverloaded  = errors.New("executor send channel full")
)

// HubConfig holds timing and sizing parameters for the ExecutorHub.
type HubConfig struct {
	PingInterval    time.Duration
	PongTimeout     time.Duration
	HintAckTimeout  time.Duration
	GracePeriod     time.Duration
	SendChannelSize int
	MaxMessageSize  int64
	ReadBufferSize  int
	WriteBufferSize int
}

// graceState tracks in-flight hints for an executor during its grace period.
type graceState struct {
	inflight map[string]time.Time // hintID -> sentAt
	timer    *time.Timer
	expireCh chan string // sends executorID when grace expires
}

// ResultHandler processes job results received from executors. This interface
// decouples the hub from the dispatch/persistence layer.
type ResultHandler interface {
	HandleResult(ctx context.Context, result *ResultMessage) error
}

// hubRequestType identifies the operation to execute in the hub goroutine.
type hubRequestType int

const (
	reqDispatchHint hubRequestType = iota
	reqDispatchCommand
	reqDrainExecutor
	reqConnectedExecutors
	reqProcessMessage
)

// hubRequest carries an operation and its payload to the hub goroutine.
// Only the fields relevant to the reqType are populated per request.
type hubRequest struct {
	reqType hubRequestType
	// Payloads (only one used per request type):
	hint    *HintMessage    // reqDispatchHint
	command *ControlCommand // reqDispatchCommand
	execID  string          // reqDrainExecutor
	conn    *ExecutorConn   // reqProcessMessage
	msgData []byte          // reqProcessMessage
	// Response channels (unbuffered for strict synchronization):
	errCh  chan error    // reqDispatchHint
	strsCh chan []string // reqConnectedExecutors
	doneCh chan struct{} // reqDrainExecutor, reqDispatchCommand, reqProcessMessage
}

// ExecutorHub manages all connected executor WebSocket connections. It uses a
// single goroutine (Run) with channel-based communication for thread-safe
// state mutation. The hub handles registration, deregistration, routing,
// grace periods, and message dispatch. All external method calls are routed
// through the hub goroutine via the requests channel to eliminate data races.
type ExecutorHub struct {
	config   HubConfig
	auth     TokenValidator
	upgrader websocket.Upgrader

	executors   map[string]*ExecutorConn        // executorID -> conn
	register    chan *ExecutorConn
	unregister  chan *ExecutorConn
	inflight    map[string]map[string]time.Time // executorID -> {hintID -> sentAt}
	hintTenants map[string]string               // hintID -> tenantID (for ack metric labeling)
	jobTenants  map[string]string               // jobID -> tenantID (for result tenant_id injection)
	hintJobs    map[string]string               // hintID -> jobID (reverse lookup for cleanup)
	grace       map[string]*graceState          // executorID -> grace period tracker
	graceExp    chan string                      // executor IDs whose grace period expired
	requests    chan hubRequest                  // unified request channel for external method calls

	resultHandler ResultHandler
	logger        *slog.Logger
	ctx           context.Context
	cancel        context.CancelFunc
	done          chan struct{}
	once          sync.Once
}

// NewExecutorHub creates a new hub with the given configuration. Call Run()
// to start the hub goroutine.
func NewExecutorHub(cfg HubConfig, auth TokenValidator, resultHandler ResultHandler, logger *slog.Logger) *ExecutorHub {
	if logger == nil {
		logger = slog.Default()
	}
	return &ExecutorHub{
		config: cfg,
		auth:   auth,
		upgrader: websocket.Upgrader{
			ReadBufferSize:  cfg.ReadBufferSize,
			WriteBufferSize: cfg.WriteBufferSize,
			CheckOrigin:     func(r *http.Request) bool { return true },
		},
		executors:     make(map[string]*ExecutorConn),
		register:      make(chan *ExecutorConn, 16),
		unregister:    make(chan *ExecutorConn, 16),
		inflight:      make(map[string]map[string]time.Time),
		hintTenants:   make(map[string]string),
		jobTenants:    make(map[string]string),
		hintJobs:      make(map[string]string),
		grace:         make(map[string]*graceState),
		graceExp:      make(chan string, 16),
		requests:      make(chan hubRequest),
		resultHandler: resultHandler,
		logger:        logger,
		done:          make(chan struct{}),
	}
}

// Run starts the hub's main event loop. It processes registration,
// deregistration, grace period expiry, and external method requests. It
// blocks until the context is canceled or Stop() is called.
func (h *ExecutorHub) Run(ctx context.Context) {
	h.ctx, h.cancel = context.WithCancel(ctx)
	defer close(h.done)

	for {
		select {
		case conn := <-h.register:
			h.handleRegister(conn)
		case conn := <-h.unregister:
			h.handleUnregister(conn)
		case executorID := <-h.graceExp:
			h.handleGraceExpiry(executorID)
		case req := <-h.requests:
			h.handleRequest(req)
		case <-h.ctx.Done():
			// Shut down: close all connections.
			for id, conn := range h.executors {
				close(conn.sendCh)
				delete(h.executors, id)
			}
			// Cancel all grace timers.
			for id, gs := range h.grace {
				gs.timer.Stop()
				delete(h.grace, id)
			}
			// Clear tracking maps on shutdown.
			h.hintTenants = nil
			h.jobTenants = nil
			h.hintJobs = nil
			return
		}
	}
}

// handleRequest dispatches a hub request to the appropriate internal handler
// and sends the response back on the request's response channel.
func (h *ExecutorHub) handleRequest(req hubRequest) {
	switch req.reqType {
	case reqDispatchHint:
		req.errCh <- h.dispatchHintInternal(req.hint)
	case reqDispatchCommand:
		h.dispatchCommandInternal(req.command)
		req.doneCh <- struct{}{}
	case reqDrainExecutor:
		h.drainExecutorInternal(req.execID)
		req.doneCh <- struct{}{}
	case reqConnectedExecutors:
		req.strsCh <- h.connectedExecutorsInternal()
	case reqProcessMessage:
		h.processMessage(req.conn, req.msgData)
		req.doneCh <- struct{}{}
	}
}

// Stop cancels the hub context and waits for the run loop to exit.
func (h *ExecutorHub) Stop() {
	h.once.Do(func() {
		if h.cancel != nil {
			h.cancel()
		}
	})
	<-h.done
}

// HandleUpgrade handles an HTTP request for WebSocket upgrade. It validates
// the auth token, upgrades the connection, and starts the read/write pump
// goroutines. The first message from the executor must be a Register message.
func (h *ExecutorHub) HandleUpgrade(w http.ResponseWriter, r *http.Request) {
	// Validate auth token if configured.
	if h.auth != nil {
		token := r.Header.Get("Authorization")
		// Strip "Bearer " prefix if present.
		token = strings.TrimPrefix(token, "Bearer ")
		_, ok := h.auth.ValidateToken(token)
		if !ok {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
	}

	ws, err := h.upgrader.Upgrade(w, r, nil)
	if err != nil {
		h.logger.Error("websocket upgrade failed", "error", err)
		return
	}

	conn := &ExecutorConn{
		hub:     h,
		ws:      ws,
		sendCh:  make(chan []byte, h.config.SendChannelSize),
		closeCh: make(chan struct{}),
	}

	go conn.writePump()
	go conn.readPump()
}

// handleRegister processes executor registration. If the executor was in a
// grace period, in-flight hints are restored.
func (h *ExecutorHub) handleRegister(conn *ExecutorConn) {
	executorID := conn.executorID
	// Check for existing connection with same ID (replace it).
	if old, ok := h.executors[executorID]; ok {
		close(old.sendCh)
		observability.WebSocketConnections.Dec()
	}

	// Check for grace period resume.
	var restoredHints []string
	if gs, ok := h.grace[executorID]; ok {
		gs.timer.Stop()
		observability.ExecutorReconnections.Inc()
		// Restore in-flight hints.
		if h.inflight[executorID] == nil {
			h.inflight[executorID] = make(map[string]time.Time)
		}
		for hintID, sentAt := range gs.inflight {
			h.inflight[executorID][hintID] = sentAt
			restoredHints = append(restoredHints, hintID)
		}
		conn.inflight = len(h.inflight[executorID])
		delete(h.grace, executorID)
		h.logger.Info("executor reconnected within grace period",
			"executor_id", executorID,
			"restored_hints", len(restoredHints),
		)
	}

	h.executors[executorID] = conn
	observability.WebSocketConnections.Inc()

	// Send RegisterAck.
	sessionID := domain.NewID().String()
	ack := RegisterAckMessage{
		SessionID:     sessionID,
		InFlightHints: restoredHints,
	}
	data, err := EncodeMessage(MsgTypeRegisterAck, ack)
	if err != nil {
		h.logger.Error("failed to encode register ack", "error", err)
		return
	}
	select {
	case conn.sendCh <- data:
	default:
		h.logger.Warn("executor send channel full during register ack", "executor_id", executorID)
	}

	h.logger.Info("executor registered",
		"executor_id", executorID,
		"tags", conn.tags,
		"max_concurrent", conn.maxConc,
		"session_id", sessionID,
	)
}

// handleUnregister starts a grace period for a disconnected executor.
func (h *ExecutorHub) handleUnregister(conn *ExecutorConn) {
	executorID := conn.executorID
	current, ok := h.executors[executorID]
	if !ok {
		return
	}
	// Only unregister if this is the current connection for this executor.
	// (Prevents stale unregister from a replaced connection.)
	if current != conn {
		return
	}

	delete(h.executors, executorID)
	close(conn.sendCh)
	observability.WebSocketConnections.Dec()

	// Start grace period: hold in-flight hints.
	inflightCopy := make(map[string]time.Time)
	if hints, ok := h.inflight[executorID]; ok {
		for k, v := range hints {
			inflightCopy[k] = v
		}
	}

	expCh := h.graceExp
	timer := time.AfterFunc(h.config.GracePeriod, func() {
		expCh <- executorID
	})

	h.grace[executorID] = &graceState{
		inflight: inflightCopy,
		timer:    timer,
		expireCh: expCh,
	}

	h.logger.Info("executor disconnected, grace period started",
		"executor_id", executorID,
		"inflight_count", len(inflightCopy),
		"grace_period", h.config.GracePeriod,
	)
}

// handleGraceExpiry cleans up in-flight hints when the grace period expires
// without the executor reconnecting.
func (h *ExecutorHub) handleGraceExpiry(executorID string) {
	gs, ok := h.grace[executorID]
	if !ok {
		return // Already reconnected or already expired.
	}
	delete(h.grace, executorID)
	delete(h.inflight, executorID)

	// Clean up tracking maps for abandoned hints to prevent memory leaks.
	for hintID := range gs.inflight {
		delete(h.hintTenants, hintID)
		if jobID, ok := h.hintJobs[hintID]; ok {
			delete(h.jobTenants, jobID)
			delete(h.hintJobs, hintID)
		}
	}

	observability.GracePeriodExpirations.Inc()

	h.logger.Warn("grace period expired, in-flight hints abandoned",
		"executor_id", executorID,
		"abandoned_hints", len(gs.inflight),
	)
}

// processMessage decodes the WSMessage envelope and dispatches based on type.
// It is called within the hub goroutine (via reqProcessMessage) to ensure
// all shared-state mutations happen in the single hub goroutine.
func (h *ExecutorHub) processMessage(conn *ExecutorConn, data []byte) {
	msg, err := DecodeMessage(data)
	if err != nil {
		h.logger.Warn("failed to decode message", "error", err)
		return
	}

	switch msg.Type {
	case MsgTypeRegister:
		var reg RegisterMessage
		if err := json.Unmarshal(msg.Payload, &reg); err != nil {
			h.logger.Warn("failed to decode register payload", "error", err)
			return
		}
		conn.executorID = reg.ExecutorID
		conn.tags = reg.Tags
		conn.maxConc = reg.MaxConcurrent
		h.handleRegister(conn)

	case MsgTypeHintAck:
		var ack HintAckMessage
		if err := json.Unmarshal(msg.Payload, &ack); err != nil {
			h.logger.Warn("failed to decode hint_ack payload", "error", err)
			return
		}
		h.handleHintAck(conn, &ack)

	case MsgTypeResult:
		var result ResultMessage
		if err := json.Unmarshal(msg.Payload, &result); err != nil {
			h.logger.Warn("failed to decode result payload", "error", err)
			return
		}
		h.handleResult(conn, &result)

	case MsgTypeCommandAck:
		var ack CommandAckMessage
		if err := json.Unmarshal(msg.Payload, &ack); err != nil {
			h.logger.Warn("failed to decode command_ack payload", "error", err)
			return
		}
		h.logger.Debug("command acknowledged",
			"executor_id", conn.executorID,
			"command_id", ack.CommandID,
			"status", ack.Status,
		)

	default:
		h.logger.Warn("unknown message type", "type", msg.Type, "executor_id", conn.executorID)
	}
}

// handleHintAck processes a hint acknowledgment from an executor.
// Called only from the hub goroutine.
func (h *ExecutorHub) handleHintAck(conn *ExecutorConn, ack *HintAckMessage) {
	h.logger.Debug("hint ack received",
		"executor_id", conn.executorID,
		"hint_id", ack.HintID,
		"status", ack.Status,
	)

	// Record ack metric with tenant_id from hint dispatch.
	tenantID := h.hintTenants[ack.HintID]
	observability.HintsAcked.WithLabelValues(tenantID, ack.Status).Inc()

	// Remove from pending ack tracking is handled via the ack timeout cancel
	// (the hint remains in inflight map until result is received).
	if ack.Status == "rejected" {
		// Executor rejected hint (e.g., at capacity). Decrement inflight
		// so it can be reassigned.
		if hints, ok := h.inflight[conn.executorID]; ok {
			delete(hints, ack.HintID)
		}
		delete(h.hintTenants, ack.HintID)
		// Clean up jobTenants via hintJobs reverse lookup.
		if jobID, ok := h.hintJobs[ack.HintID]; ok {
			delete(h.jobTenants, jobID)
			delete(h.hintJobs, ack.HintID)
		}
		conn.inflight--
		if conn.inflight < 0 {
			conn.inflight = 0
		}
	}

	// Update capacity tracking from executor-reported values.
	if ack.MaxSlots > 0 {
		conn.maxConc = ack.MaxSlots
		conn.inflight = ack.InFlight
		conn.lastCapacityAt = time.Now()

		available := ack.MaxSlots - ack.InFlight
		if available < 0 {
			available = 0
		}
		observability.ExecutorAvailableSlots.WithLabelValues(conn.executorID).Set(float64(available))
		observability.ExecutorMaxSlots.WithLabelValues(conn.executorID).Set(float64(ack.MaxSlots))
	}
}

// handleResult processes a job result from an executor.
// Called only from the hub goroutine.
func (h *ExecutorHub) handleResult(conn *ExecutorConn, result *ResultMessage) {
	// Decrement inflight count.
	if hints, ok := h.inflight[conn.executorID]; ok {
		delete(hints, result.JobID)
	}
	conn.inflight--
	if conn.inflight < 0 {
		conn.inflight = 0
	}

	// Inject tenant_id from jobTenants tracking map (server-side injection).
	tenantID := h.jobTenants[result.JobID]
	result.TenantID = tenantID
	if tenantID == "" {
		h.logger.Warn("tenant_id not found for result, tracking map may have been evicted",
			"job_id", result.JobID,
		)
	}
	// Clean up tracking maps. Note: hintTenants is keyed by hintID (not jobID)
	// so it is cleaned up in handleHintAck, not here.
	delete(h.jobTenants, result.JobID)

	h.logger.Info("job result received",
		"executor_id", conn.executorID,
		"job_id", result.JobID,
		"schedule_id", result.ScheduleID,
		"status", result.Status,
		"duration_ms", result.DurationMs,
		"tenant_id", result.TenantID,
	)

	if h.resultHandler != nil {
		if err := h.resultHandler.HandleResult(h.ctx, result); err != nil {
			h.logger.Error("failed to handle result",
				"error", err,
				"job_id", result.JobID,
			)
		}
	}
}

// DispatchHint routes a hint to the least-loaded executor. It sends the
// request through the hub goroutine for race-free shared-state access.
// Returns ErrNoExecutorAvailable if no executor matches, or
// ErrExecutorOverloaded if the best executor's channel is full.
func (h *ExecutorHub) DispatchHint(hint *HintMessage) error {
	req := hubRequest{
		reqType: reqDispatchHint,
		hint:    hint,
		errCh:   make(chan error),
	}
	select {
	case h.requests <- req:
		return <-req.errCh
	case <-h.done:
		return context.Canceled
	}
}

// dispatchHintInternal is the hub-goroutine-only implementation of DispatchHint.
// It routes a hint to the least-loaded executor with a non-blocking send.
func (h *ExecutorHub) dispatchHintInternal(hint *HintMessage) error {
	conn, err := h.routeHint(hint)
	if err != nil {
		return err
	}

	data, err := EncodeMessage(MsgTypeHint, hint)
	if err != nil {
		return err
	}

	// Non-blocking send to avoid starvation (RESEARCH.md anti-pattern).
	select {
	case conn.sendCh <- data:
	default:
		h.logger.Warn("executor send channel full",
			"executor_id", conn.executorID,
			"hint_id", hint.HintID,
		)
		return ErrExecutorOverloaded
	}

	observability.HintsDispatched.WithLabelValues(hint.TenantID).Inc()

	// Track in-flight hint.
	if h.inflight[conn.executorID] == nil {
		h.inflight[conn.executorID] = make(map[string]time.Time)
	}
	h.inflight[conn.executorID][hint.HintID] = time.Now()
	h.hintTenants[hint.HintID] = hint.TenantID
	h.jobTenants[hint.JobID] = hint.TenantID
	h.hintJobs[hint.HintID] = hint.JobID
	conn.inflight++

	// Start ack timeout timer.
	executorID := conn.executorID
	hintID := hint.HintID
	time.AfterFunc(h.config.HintAckTimeout, func() {
		// This runs in a timer goroutine. We only log a warning here;
		// actual reassignment is handled by the recovery scanner.
		h.logger.Warn("hint ack timeout",
			"executor_id", executorID,
			"hint_id", hintID,
		)
	})

	return nil
}

// routeHint selects the least-loaded executor that matches the hint's
// requirements. It skips draining executors, those at capacity, and those
// with stale capacity reports (>2x PingInterval since last report).
// Called only from the hub goroutine.
func (h *ExecutorHub) routeHint(hint *HintMessage) (*ExecutorConn, error) {
	var best *ExecutorConn
	bestLoad := int(^uint(0) >> 1) // max int

	staleThreshold := 2 * h.config.PingInterval

	for _, conn := range h.executors {
		if conn.isDraining {
			continue
		}
		if conn.inflight >= conn.maxConc {
			continue
		}
		// Skip executors with stale capacity reports (conservative: treat as full).
		// Zero lastCapacityAt means executor has never reported capacity -- do NOT
		// treat as stale; it uses the initial maxConc from registration.
		if !conn.lastCapacityAt.IsZero() && time.Since(conn.lastCapacityAt) > staleThreshold {
			continue
		}
		if conn.inflight < bestLoad {
			best = conn
			bestLoad = conn.inflight
		}
	}

	if best == nil {
		return nil, ErrNoExecutorAvailable
	}
	return best, nil
}

// DispatchCommand sends a control command to connected executors via the hub
// goroutine. If TargetType is "executor", only the targeted executor receives
// it. Otherwise, all connected executors receive the command.
func (h *ExecutorHub) DispatchCommand(cmd *ControlCommand) {
	req := hubRequest{
		reqType: reqDispatchCommand,
		command: cmd,
		doneCh:  make(chan struct{}),
	}
	select {
	case h.requests <- req:
		<-req.doneCh
	case <-h.done:
	}
}

// dispatchCommandInternal is the hub-goroutine-only implementation of
// DispatchCommand.
func (h *ExecutorHub) dispatchCommandInternal(cmd *ControlCommand) {
	data, err := EncodeMessage(MsgTypeCommand, cmd)
	if err != nil {
		h.logger.Error("failed to encode command", "error", err, "command_id", cmd.CommandID)
		return
	}

	if cmd.TargetType == "executor" && cmd.TargetID != "" {
		if conn, ok := h.executors[cmd.TargetID]; ok {
			select {
			case conn.sendCh <- data:
			default:
				h.logger.Warn("executor send channel full for command",
					"executor_id", conn.executorID,
					"command_id", cmd.CommandID,
				)
			}
		}
		return
	}

	// Broadcast to all executors.
	for _, conn := range h.executors {
		select {
		case conn.sendCh <- data:
		default:
			h.logger.Warn("executor send channel full for broadcast command",
				"executor_id", conn.executorID,
				"command_id", cmd.CommandID,
			)
		}
	}
}

// DrainExecutor marks an executor (or all executors) as draining via the hub
// goroutine. Draining executors are skipped by routeHint but continue to
// process in-flight work.
func (h *ExecutorHub) DrainExecutor(executorID string) {
	req := hubRequest{
		reqType: reqDrainExecutor,
		execID:  executorID,
		doneCh:  make(chan struct{}),
	}
	select {
	case h.requests <- req:
		<-req.doneCh
	case <-h.done:
	}
}

// drainExecutorInternal is the hub-goroutine-only implementation of
// DrainExecutor.
func (h *ExecutorHub) drainExecutorInternal(executorID string) {
	if executorID == "" {
		// Fleet-wide drain.
		for _, conn := range h.executors {
			conn.isDraining = true
		}
		h.logger.Info("fleet-wide drain initiated")
		return
	}
	if conn, ok := h.executors[executorID]; ok {
		conn.isDraining = true
		h.logger.Info("executor drain initiated", "executor_id", executorID)
	}
}

// ConnectedExecutors returns a list of currently connected executor IDs via
// the hub goroutine for race-free access.
func (h *ExecutorHub) ConnectedExecutors() []string {
	req := hubRequest{
		reqType: reqConnectedExecutors,
		strsCh:  make(chan []string),
	}
	select {
	case h.requests <- req:
		return <-req.strsCh
	case <-h.done:
		return nil
	}
}

// connectedExecutorsInternal is the hub-goroutine-only implementation of
// ConnectedExecutors.
func (h *ExecutorHub) connectedExecutorsInternal() []string {
	ids := make([]string, 0, len(h.executors))
	for id := range h.executors {
		ids = append(ids, id)
	}
	return ids
}
