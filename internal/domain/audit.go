package domain

import (
	"encoding/json"
	"time"

	"github.com/oklog/ulid/v2"
)

// AuditLog represents an immutable audit trail entry.
// No FSM -- append-only, no updates, no deletes.
type AuditLog struct {
	ID         ulid.ULID
	TenantID   ulid.ULID
	EntityType string
	EntityID   string
	Action     string
	OldState   *string
	NewState   *string
	Actor      string
	Metadata   json.RawMessage
	CreatedAt  time.Time
}
