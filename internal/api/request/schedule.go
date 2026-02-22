package request

import (
	"encoding/json"
	"time"
)

// CreateCronRequest is the request DTO for POST /v1/schedules/cron.
type CreateCronRequest struct {
	CronExpr      string            `json:"cron_expr" validate:"required,cron_expr"`
	Timezone      string            `json:"timezone" validate:"required,iana_tz"`
	HandlerRef    string            `json:"handler_ref" validate:"required,min=1,max=255"`
	MisfirePolicy string            `json:"misfire_policy" validate:"required,misfire_policy"`
	Payload       json.RawMessage   `json:"payload"`
	Labels        map[string]string `json:"labels"`
	DependsOn     []string          `json:"depends_on" validate:"dive,ulid"`
	EndAt         *time.Time        `json:"end_at"`
	MaxRetries    *int              `json:"max_retries" validate:"omitempty,min=0,max=100"`
	TimeoutMs     *int64            `json:"timeout_ms" validate:"omitempty,min=1000"`
	Backoff       *BackoffConfig    `json:"backoff"`
}

// CreateIntervalRequest is the request DTO for POST /v1/schedules/interval.
type CreateIntervalRequest struct {
	IntervalMs    int64             `json:"interval_ms" validate:"required,min=1000"`
	StartAt       time.Time         `json:"start_at" validate:"required"`
	Timezone      string            `json:"timezone" validate:"required,iana_tz"`
	HandlerRef    string            `json:"handler_ref" validate:"required,min=1,max=255"`
	MisfirePolicy string            `json:"misfire_policy" validate:"required,misfire_policy"`
	Payload       json.RawMessage   `json:"payload"`
	Labels        map[string]string `json:"labels"`
	DependsOn     []string          `json:"depends_on" validate:"dive,ulid"`
	EndAt         *time.Time        `json:"end_at"`
	MaxRetries    *int              `json:"max_retries" validate:"omitempty,min=0,max=100"`
	TimeoutMs     *int64            `json:"timeout_ms" validate:"omitempty,min=1000"`
	Backoff       *BackoffConfig    `json:"backoff"`
}

// CreateOneTimeRequest is the request DTO for POST /v1/schedules/one-time.
type CreateOneTimeRequest struct {
	StartAt       time.Time         `json:"start_at" validate:"required"`
	Timezone      string            `json:"timezone" validate:"required,iana_tz"`
	HandlerRef    string            `json:"handler_ref" validate:"required,min=1,max=255"`
	MisfirePolicy string            `json:"misfire_policy" validate:"required,misfire_policy"`
	Payload       json.RawMessage   `json:"payload"`
	Labels        map[string]string `json:"labels"`
	DependsOn     []string          `json:"depends_on" validate:"dive,ulid"`
	MaxRetries    *int              `json:"max_retries" validate:"omitempty,min=0,max=100"`
	TimeoutMs     *int64            `json:"timeout_ms" validate:"omitempty,min=1000"`
	Backoff       *BackoffConfig    `json:"backoff"`
}

// UpdateScheduleRequest is the request DTO for PATCH /v1/schedules/{id}.
type UpdateScheduleRequest struct {
	Timezone      *string           `json:"timezone" validate:"omitempty,iana_tz"`
	MisfirePolicy *string           `json:"misfire_policy" validate:"omitempty,misfire_policy"`
	Payload       json.RawMessage   `json:"payload"`
	Labels        map[string]string `json:"labels"`
	DependsOn     *[]string         `json:"depends_on" validate:"omitempty,dive,ulid"`
	EndAt         *time.Time        `json:"end_at"`
	MaxRetries    *int              `json:"max_retries" validate:"omitempty,min=0,max=100"`
	TimeoutMs     *int64            `json:"timeout_ms" validate:"omitempty,min=1000"`
	Backoff       *BackoffConfig    `json:"backoff"`
	Version       int64             `json:"version" validate:"required,min=1"`
}

// BackoffConfig describes the retry backoff strategy for a schedule.
type BackoffConfig struct {
	Type        string `json:"type" validate:"required,oneof=exponential linear constant"`
	BaseDelayMs int64  `json:"base_delay_ms" validate:"required,min=100"`
	MaxDelayMs  int64  `json:"max_delay_ms" validate:"required,min=100"`
	Jitter      bool   `json:"jitter"`
}

// BatchRequest is the request DTO for POST /v1/schedules/batch.
type BatchRequest struct {
	Operation string          `json:"operation" validate:"required,oneof=create delete"`
	Items     json.RawMessage `json:"items" validate:"required"`
}

// BatchDeleteItem represents a single item in a batch delete operation.
type BatchDeleteItem struct {
	ID string `json:"id" validate:"required,ulid"`
}
