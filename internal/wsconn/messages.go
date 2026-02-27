// Package wsconn provides server-side WebSocket infrastructure for
// scheduler-executor communication. It includes message types, connection
// management, authentication, and executor routing.
package wsconn

import (
	"encoding/json"
	"fmt"
	"time"
)

// Message type constants identify the payload type within a WSMessage envelope.
const (
	MsgTypeRegister   = "register"
	MsgTypeRegisterAck = "register_ack"
	MsgTypeHint       = "hint"
	MsgTypeHintAck    = "hint_ack"
	MsgTypeResult     = "result"
	MsgTypeCommand    = "command"
	MsgTypeCommandAck = "command_ack"
)

// WSMessage is the envelope for all WebSocket messages. The Type field
// identifies the payload schema; Payload carries the type-specific JSON.
type WSMessage struct {
	Type    string          `json:"type"`
	Payload json.RawMessage `json:"payload"`
}

// RegisterMessage is sent by an executor after WebSocket upgrade to declare
// its identity, capability tags, and concurrency limit.
type RegisterMessage struct {
	ExecutorID    string   `json:"executor_id"`
	Tags          []string `json:"tags"`
	MaxConcurrent int      `json:"max_concurrent"`
}

// RegisterAckMessage is sent by the scheduler in response to a Register.
// SessionID is a ULID identifying this session. InFlightHints lists hint IDs
// restored from a grace period reconnect (nil/empty for fresh connections).
type RegisterAckMessage struct {
	SessionID     string   `json:"session_id"`
	InFlightHints []string `json:"inflight_hints,omitempty"`
}

// HintMessage is a minimal dispatch hint pushed from scheduler to executor.
// The executor uses the hint to fetch full job details if needed.
type HintMessage struct {
	HintID        string `json:"hint_id"`
	JobID         string `json:"job_id"`
	ScheduleID    string `json:"schedule_id"`
	ScheduledTime string `json:"scheduled_time"` // RFC3339
	TenantID      string `json:"tenant_id"`
}

// HintAckMessage is the executor's acknowledgment of a received hint.
// Status is "accepted" or "rejected".
// InFlight and MaxSlots are optional capacity fields reported by the executor
// (omitted when zero for backward compatibility).
type HintAckMessage struct {
	HintID   string `json:"hint_id"`
	Status   string `json:"status"`
	InFlight int    `json:"in_flight,omitempty"` // Current active job count on executor
	MaxSlots int    `json:"max_slots,omitempty"` // Max concurrent capacity
}

// ResultMessage reports job execution outcome from executor to scheduler.
type ResultMessage struct {
	JobID      string  `json:"job_id"`
	ScheduleID string  `json:"schedule_id"`
	Status     string  `json:"status"` // succeeded, failed
	Error      *string `json:"error,omitempty"`
	ResultCode *string `json:"result_code,omitempty"`
	DurationMs int64   `json:"duration_ms"`
	TenantID   string  `json:"-"` // Server-injected; not serialized from executor
}

// ControlCommand is pushed from scheduler to executors for operational control.
// TTLSeconds is used instead of time.Duration for JSON serialization simplicity.
type ControlCommand struct {
	CommandID  string          `json:"command_id"`
	Version    int64           `json:"version"`
	TTLSeconds int64           `json:"ttl_seconds"`
	Action     string          `json:"action"`      // pause, resume, drain
	TargetType string          `json:"target_type"` // schedule, executor, system
	TargetID   string          `json:"target_id"`
	IssuedAt   time.Time       `json:"issued_at"`
	Params     json.RawMessage `json:"params,omitempty"`
}

// CommandAckMessage is the executor's acknowledgment of a control command.
// Status is "accepted", "rejected", or "expired".
type CommandAckMessage struct {
	CommandID string `json:"command_id"`
	Status    string `json:"status"`
}

// EncodeMessage creates a JSON-encoded WSMessage envelope from a message type
// and payload. The payload is first marshaled to JSON, then wrapped in the
// envelope.
func EncodeMessage(msgType string, payload interface{}) ([]byte, error) {
	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("marshal payload: %w", err)
	}
	msg := WSMessage{
		Type:    msgType,
		Payload: payloadBytes,
	}
	return json.Marshal(msg)
}

// DecodeMessage parses a JSON-encoded WSMessage envelope. The Payload remains
// as raw JSON for the caller to unmarshal into the appropriate type based on
// WSMessage.Type.
func DecodeMessage(data []byte) (*WSMessage, error) {
	var msg WSMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return nil, fmt.Errorf("unmarshal message: %w", err)
	}
	return &msg, nil
}
