package domain

import (
	"encoding/json"
	"time"

	"github.com/oklog/ulid/v2"
)

// DeadLetter represents a permanently failed job that has been moved
// to the dead letter queue. No FSM -- this is terminal storage.
// Replay creates a new job with a reference back to the dead letter entry.
type DeadLetter struct {
	ID           ulid.ULID
	TenantID     ulid.ULID
	JobID        ulid.ULID
	ScheduleID   ulid.ULID
	FinalError   *string
	FinalState   string
	AttemptCount int
	Metadata     json.RawMessage
	CreatedAt    time.Time
}
