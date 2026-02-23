package domain

import (
	"encoding/json"
	"time"

	"github.com/oklog/ulid/v2"
)

// ScheduleDefinition represents the immutable definition of a schedule.
// No FSM -- this entity stores the schedule configuration and does not
// have lifecycle state transitions. State is managed by ScheduleState.
type ScheduleDefinition struct {
	ID                ulid.ULID
	TenantID          ulid.ULID
	Version           int64
	Type              string // "one_time", "cron", "interval"
	PartitionID       int
	CronExpr          *string
	IntervalMs        *int64
	Timezone          string
	StartAt           *time.Time
	EndAt             *time.Time
	MisfirePolicy     string
	GraceWindowMs     *int64
	MaxCatchup        *int
	PayloadTemplate   json.RawMessage
	HandlerRef        string
	IdempotencyKeyTpl *string
	TimeoutMs         int64
	RetryConfig       json.RawMessage
	Metadata          json.RawMessage
	DependsOn         []ulid.ULID       // DAG dependency schedule IDs (stored as JSONB array in DB)
	Labels            map[string]string  // Arbitrary user metadata key-value pairs
	DeletedAt         *time.Time
	CreatedAt         time.Time
	UpdatedAt         time.Time
}
