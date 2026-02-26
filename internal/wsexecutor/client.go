package wsexecutor

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/tickengine/tick-engine/internal/wsconn"
)

// ClientConfig holds configuration for an ExecutorClient.
type ClientConfig struct {
	// ServerURL is the WebSocket URL to connect to (e.g., "ws://localhost:8081/ws").
	ServerURL string
	// ExecutorID is the persistent executor identity that survives restarts.
	ExecutorID string
	// Tags are capability tags for targeted dispatch routing (e.g., "gpu", "region-us").
	Tags []string
	// MaxConcurrent is the concurrency limit declared to the scheduler.
	MaxConcurrent int
	// AuthToken is the pre-shared token for Authorization header.
	AuthToken string
	// InitialBackoff is the starting backoff duration for reconnection (default 1s).
	InitialBackoff time.Duration
	// MaxBackoff is the maximum backoff duration (default 30s).
	MaxBackoff time.Duration
	// PingInterval is how often the client sends pings (default 15s).
	PingInterval time.Duration
	// PongTimeout is how long the client waits for a pong before considering
	// the connection dead (default 45s).
	PongTimeout time.Duration
	// MaxMessageSize is the maximum inbound message size in bytes (default 65536).
	MaxMessageSize int64
}

// applyDefaults fills zero-valued fields with sensible defaults.
func (c *ClientConfig) applyDefaults() {
	if c.InitialBackoff == 0 {
		c.InitialBackoff = 1 * time.Second
	}
	if c.MaxBackoff == 0 {
		c.MaxBackoff = 30 * time.Second
	}
	if c.PingInterval == 0 {
		c.PingInterval = 15 * time.Second
	}
	if c.PongTimeout == 0 {
		c.PongTimeout = 45 * time.Second
	}
	if c.MaxMessageSize == 0 {
		c.MaxMessageSize = 65536
	}
}

// writeDeadline is the time allowed to write a message to the peer.
const clientWriteDeadline = 10 * time.Second

// dedupCleanupInterval is how often expired entries are removed from the
// command dedup map.
const dedupCleanupInterval = 1 * time.Minute

// dedupMaxAge is the maximum age of entries in the command dedup map.
const dedupMaxAge = 10 * time.Minute

// ExecutorClient is a reconnecting WebSocket client that connects to the
// scheduler, registers with a persistent executor ID, receives dispatch hints,
// invokes the HintHandler, and reports results back.
type ExecutorClient struct {
	config      ClientConfig
	hintHandler HintHandler
	cmdHandler  CommandHandler // may be nil
	dialer      websocket.Dialer
	logger      *slog.Logger
	sem         chan struct{}          // concurrency limiter
	commandDedup map[string]time.Time // command_id -> received_at
	mu           sync.Mutex           // protects commandDedup
}

// NewExecutorClient creates a new executor client. The hintHandler is required;
// cmdHandler may be nil (commands will be acknowledged but ignored).
func NewExecutorClient(cfg ClientConfig, hintHandler HintHandler, cmdHandler CommandHandler, logger *slog.Logger) *ExecutorClient {
	if cfg.ServerURL == "" {
		panic("wsexecutor: ServerURL is required")
	}
	if cfg.ExecutorID == "" {
		panic("wsexecutor: ExecutorID is required")
	}
	if cfg.MaxConcurrent <= 0 {
		panic("wsexecutor: MaxConcurrent must be > 0")
	}
	if hintHandler == nil {
		panic("wsexecutor: HintHandler is required")
	}
	if logger == nil {
		logger = slog.Default()
	}
	cfg.applyDefaults()

	return &ExecutorClient{
		config:       cfg,
		hintHandler:  hintHandler,
		cmdHandler:   cmdHandler,
		dialer:       websocket.Dialer{},
		logger:       logger,
		sem:          make(chan struct{}, cfg.MaxConcurrent),
		commandDedup: make(map[string]time.Time),
	}
}

// Run is the main loop. It connects to the scheduler with backoff, runs a
// session, and reconnects on failure. It exits when ctx is cancelled.
func (c *ExecutorClient) Run(ctx context.Context) error {
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		conn, err := c.connectWithBackoff(ctx)
		if err != nil {
			return err // ctx cancelled
		}

		sessionErr := c.runSession(ctx, conn)
		conn.Close()

		if ctx.Err() != nil {
			return ctx.Err()
		}

		c.logger.Warn("session ended, will reconnect",
			"error", sessionErr,
			"executor_id", c.config.ExecutorID,
		)
	}
}

// connectWithBackoff dials the scheduler with exponential backoff and jitter.
// Backoff: start at InitialBackoff, double each attempt, cap at MaxBackoff.
// Jitter: random fraction [0, backoff/2).
func (c *ExecutorClient) connectWithBackoff(ctx context.Context) (*websocket.Conn, error) {
	backoff := c.config.InitialBackoff
	attempt := 0

	for {
		header := http.Header{}
		if c.config.AuthToken != "" {
			header.Set("Authorization", "Bearer "+c.config.AuthToken)
		}

		conn, _, err := c.dialer.DialContext(ctx, c.config.ServerURL, header)
		if err == nil {
			if attempt > 0 {
				c.logger.Info("reconnected to scheduler",
					"executor_id", c.config.ExecutorID,
					"attempts", attempt+1,
				)
			}
			return conn, nil
		}

		if ctx.Err() != nil {
			return nil, ctx.Err()
		}

		// Add jitter: random fraction [0, backoff/2).
		jitter := time.Duration(rand.Int64N(int64(backoff / 2)))
		wait := backoff + jitter

		c.logger.Debug("connection failed, backing off",
			"error", err,
			"backoff", wait,
			"attempt", attempt+1,
		)

		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return nil, ctx.Err()
		}

		// Double backoff, cap at max.
		backoff *= 2
		if backoff > c.config.MaxBackoff {
			backoff = c.config.MaxBackoff
		}
		attempt++
	}
}

// runSession manages a single WebSocket session: register, read messages,
// dispatch hints, and report results.
func (c *ExecutorClient) runSession(ctx context.Context, conn *websocket.Conn) error {
	// 1. Send Register message.
	regMsg := wsconn.RegisterMessage{
		ExecutorID:    c.config.ExecutorID,
		Tags:          c.config.Tags,
		MaxConcurrent: c.config.MaxConcurrent,
	}
	regData, err := wsconn.EncodeMessage(wsconn.MsgTypeRegister, regMsg)
	if err != nil {
		return fmt.Errorf("encode register: %w", err)
	}
	conn.SetWriteDeadline(time.Now().Add(clientWriteDeadline))
	if err := conn.WriteMessage(websocket.TextMessage, regData); err != nil {
		return fmt.Errorf("send register: %w", err)
	}

	// 2. Read RegisterAck.
	conn.SetReadLimit(c.config.MaxMessageSize)
	conn.SetReadDeadline(time.Now().Add(c.config.PongTimeout))
	_, ackData, err := conn.ReadMessage()
	if err != nil {
		return fmt.Errorf("read register ack: %w", err)
	}
	ackMsg, err := wsconn.DecodeMessage(ackData)
	if err != nil {
		return fmt.Errorf("decode register ack: %w", err)
	}
	if ackMsg.Type != wsconn.MsgTypeRegisterAck {
		return fmt.Errorf("expected register_ack, got %q", ackMsg.Type)
	}
	var ack wsconn.RegisterAckMessage
	if err := json.Unmarshal(ackMsg.Payload, &ack); err != nil {
		return fmt.Errorf("unmarshal register ack: %w", err)
	}
	c.logger.Info("registered with scheduler",
		"executor_id", c.config.ExecutorID,
		"session_id", ack.SessionID,
		"inflight_hints", len(ack.InFlightHints),
	)

	// 3. Start writePump goroutine.
	sendCh := make(chan []byte, 64)
	writeCtx, writeCancel := context.WithCancel(ctx)
	defer writeCancel()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		c.writePump(writeCtx, conn, sendCh)
	}()

	// 4. Start dedup cleanup ticker.
	dedupTicker := time.NewTicker(dedupCleanupInterval)
	defer dedupTicker.Stop()
	go func() {
		for {
			select {
			case <-dedupTicker.C:
				c.cleanupDedup()
			case <-writeCtx.Done():
				return
			}
		}
	}()

	// 5. readPump loop.
	conn.SetPongHandler(func(string) error {
		conn.SetReadDeadline(time.Now().Add(c.config.PongTimeout))
		return nil
	})

	for {
		conn.SetReadDeadline(time.Now().Add(c.config.PongTimeout))
		_, data, err := conn.ReadMessage()
		if err != nil {
			writeCancel()
			wg.Wait()
			return fmt.Errorf("read message: %w", err)
		}

		msg, err := wsconn.DecodeMessage(data)
		if err != nil {
			c.logger.Warn("failed to decode message", "error", err)
			continue
		}

		switch msg.Type {
		case wsconn.MsgTypeHint:
			c.handleHint(ctx, msg.Payload, sendCh)

		case wsconn.MsgTypeCommand:
			c.handleCommand(ctx, msg.Payload, sendCh)

		default:
			c.logger.Warn("unknown message type from scheduler", "type", msg.Type)
		}
	}
}

// handleHint processes a received hint: ack, dispatch to handler, report result.
func (c *ExecutorClient) handleHint(ctx context.Context, payload json.RawMessage, sendCh chan<- []byte) {
	var hint wsconn.HintMessage
	if err := json.Unmarshal(payload, &hint); err != nil {
		c.logger.Warn("failed to decode hint", "error", err)
		return
	}

	// Try to acquire a semaphore slot (non-blocking).
	select {
	case c.sem <- struct{}{}:
		// Acquired slot -- send accepted ack.
		c.sendHintAck(hint.HintID, "accepted", sendCh)

		// Spawn goroutine to execute the hint.
		go func() {
			defer func() { <-c.sem }()

			start := time.Now()
			result := c.hintHandler.HandleHint(ctx, &hint)
			if result.DurationMs == 0 {
				result.DurationMs = time.Since(start).Milliseconds()
			}

			resultMsg := wsconn.ResultMessage{
				JobID:      hint.JobID,
				ScheduleID: hint.ScheduleID,
				Status:     result.Status,
				Error:      result.Error,
				ResultCode: result.ResultCode,
				DurationMs: result.DurationMs,
			}
			data, err := wsconn.EncodeMessage(wsconn.MsgTypeResult, resultMsg)
			if err != nil {
				c.logger.Error("failed to encode result", "error", err, "job_id", hint.JobID)
				return
			}
			select {
			case sendCh <- data:
			case <-ctx.Done():
			}
		}()

	default:
		// At capacity -- reject the hint.
		c.sendHintAck(hint.HintID, "rejected", sendCh)
		c.logger.Debug("hint rejected, at capacity",
			"hint_id", hint.HintID,
			"max_concurrent", c.config.MaxConcurrent,
		)
	}
}

// sendHintAck sends a HintAck message with the given status. It includes
// the executor's current in-flight count and max slots for capacity reporting.
func (c *ExecutorClient) sendHintAck(hintID, status string, sendCh chan<- []byte) {
	// Compute current in-flight count from semaphore occupancy.
	inFlight := len(c.sem)
	ack := wsconn.HintAckMessage{
		HintID:   hintID,
		Status:   status,
		InFlight: inFlight,
		MaxSlots: c.config.MaxConcurrent,
	}
	data, err := wsconn.EncodeMessage(wsconn.MsgTypeHintAck, ack)
	if err != nil {
		c.logger.Error("failed to encode hint ack", "error", err)
		return
	}
	select {
	case sendCh <- data:
	default:
		c.logger.Warn("send channel full, dropping hint ack", "hint_id", hintID)
	}
}

// handleCommand processes a received control command: check TTL, dedup, dispatch.
func (c *ExecutorClient) handleCommand(ctx context.Context, payload json.RawMessage, sendCh chan<- []byte) {
	var cmd wsconn.ControlCommand
	if err := json.Unmarshal(payload, &cmd); err != nil {
		c.logger.Warn("failed to decode command", "error", err)
		return
	}

	// Check TTL: if IssuedAt + TTLSeconds < now, command is expired.
	if cmd.TTLSeconds > 0 {
		expiry := cmd.IssuedAt.Add(time.Duration(cmd.TTLSeconds) * time.Second)
		if time.Now().After(expiry) {
			c.logger.Debug("command expired",
				"command_id", cmd.CommandID,
				"issued_at", cmd.IssuedAt,
				"ttl_seconds", cmd.TTLSeconds,
			)
			c.sendCommandAck(cmd.CommandID, "expired", sendCh)
			return
		}
	}

	// Check dedup: if command_id already seen, ack idempotently.
	c.mu.Lock()
	if _, seen := c.commandDedup[cmd.CommandID]; seen {
		c.mu.Unlock()
		c.logger.Debug("duplicate command, acking idempotently", "command_id", cmd.CommandID)
		c.sendCommandAck(cmd.CommandID, "accepted", sendCh)
		return
	}
	c.commandDedup[cmd.CommandID] = time.Now()
	c.mu.Unlock()

	// Dispatch to handler (if non-nil).
	if c.cmdHandler != nil {
		if err := c.cmdHandler.HandleCommand(ctx, &cmd); err != nil {
			c.logger.Error("command handler failed",
				"error", err,
				"command_id", cmd.CommandID,
			)
		}
	}

	c.sendCommandAck(cmd.CommandID, "accepted", sendCh)
}

// sendCommandAck sends a CommandAck message with the given status.
func (c *ExecutorClient) sendCommandAck(commandID, status string, sendCh chan<- []byte) {
	ack := wsconn.CommandAckMessage{
		CommandID: commandID,
		Status:    status,
	}
	data, err := wsconn.EncodeMessage(wsconn.MsgTypeCommandAck, ack)
	if err != nil {
		c.logger.Error("failed to encode command ack", "error", err)
		return
	}
	select {
	case sendCh <- data:
	default:
		c.logger.Warn("send channel full, dropping command ack", "command_id", commandID)
	}
}

// writePump reads from sendCh and writes to the WebSocket connection. It also
// sends periodic pings. Exits when ctx is cancelled or sendCh is closed.
func (c *ExecutorClient) writePump(ctx context.Context, conn *websocket.Conn, sendCh <-chan []byte) {
	ticker := time.NewTicker(c.config.PingInterval)
	defer ticker.Stop()

	for {
		select {
		case msg, ok := <-sendCh:
			if !ok {
				return
			}
			conn.SetWriteDeadline(time.Now().Add(clientWriteDeadline))
			if err := conn.WriteMessage(websocket.TextMessage, msg); err != nil {
				c.logger.Debug("write error in writePump", "error", err)
				return
			}

		case <-ticker.C:
			conn.SetWriteDeadline(time.Now().Add(clientWriteDeadline))
			if err := conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				c.logger.Debug("ping write error", "error", err)
				return
			}

		case <-ctx.Done():
			// Send close frame.
			conn.SetWriteDeadline(time.Now().Add(clientWriteDeadline))
			conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
			return
		}
	}
}

// cleanupDedup removes entries from the command dedup map older than dedupMaxAge.
func (c *ExecutorClient) cleanupDedup() {
	c.mu.Lock()
	defer c.mu.Unlock()
	cutoff := time.Now().Add(-dedupMaxAge)
	for id, receivedAt := range c.commandDedup {
		if receivedAt.Before(cutoff) {
			delete(c.commandDedup, id)
		}
	}
}
