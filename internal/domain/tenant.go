package domain

import (
	"encoding/json"
	"time"

	"github.com/oklog/ulid/v2"
)

// Tenant states.
const (
	TenantStateActive      State = "active"
	TenantStateSuspended   State = "suspended"
	TenantStateDeactivated State = "deactivated"
)

// TenantTransitions defines valid state transitions for tenants.
// Terminal: deactivated (no outbound transitions).
var TenantTransitions = map[State][]State{
	TenantStateActive:    {TenantStateSuspended, TenantStateDeactivated},
	TenantStateSuspended: {TenantStateActive, TenantStateDeactivated},
}

// Tenant represents a tenant in the system.
type Tenant struct {
	ID        ulid.ULID
	Name      string
	State     State
	Config    json.RawMessage
	Version   int64
	CreatedAt time.Time
	UpdatedAt time.Time
}

// TenantQuotaConfig represents the quota limits extracted from Tenant.Config JSONB.
// Default values are applied when fields are zero or config is nil.
type TenantQuotaConfig struct {
	MaxSchedules          int     `json:"max_schedules"`
	MaxConcurrentJobs     int     `json:"max_concurrent_jobs"`
	QPSLimit              float64 `json:"qps_limit"`
	QPSBurst              int     `json:"qps_burst"`
	BackpressureHighWater int     `json:"backpressure_high_water"` // 0 = use system default
	BackpressureLowWater  int     `json:"backpressure_low_water"`  // 0 = use system default
}

// DefaultQuotaConfig returns sensible defaults for tenants without explicit quota config.
func DefaultQuotaConfig() TenantQuotaConfig {
	return TenantQuotaConfig{
		MaxSchedules:      1000,
		MaxConcurrentJobs: 100,
		QPSLimit:          50.0,
		QPSBurst:          10,
	}
}

// ParseQuotaConfig extracts quota configuration from a tenant's config JSONB.
// Returns defaults for nil or empty config, fills in zero values with defaults.
func ParseQuotaConfig(raw json.RawMessage) TenantQuotaConfig {
	defaults := DefaultQuotaConfig()
	if len(raw) == 0 || string(raw) == "null" {
		return defaults
	}
	var wrapper struct {
		Quotas TenantQuotaConfig `json:"quotas"`
	}
	if err := json.Unmarshal(raw, &wrapper); err != nil {
		return defaults
	}
	cfg := wrapper.Quotas
	if cfg.MaxSchedules <= 0 {
		cfg.MaxSchedules = defaults.MaxSchedules
	}
	if cfg.MaxConcurrentJobs <= 0 {
		cfg.MaxConcurrentJobs = defaults.MaxConcurrentJobs
	}
	if cfg.QPSLimit <= 0 {
		cfg.QPSLimit = defaults.QPSLimit
	}
	if cfg.QPSBurst <= 0 {
		cfg.QPSBurst = defaults.QPSBurst
	}
	return cfg
}

// TransitionTo attempts to transition the tenant to the given state.
// Returns nil on success, *ErrInvalidTransition on failure.
// On success, increments Version and updates UpdatedAt.
func (t *Tenant) TransitionTo(to State) error {
	if err := ValidateTransition("tenant", TenantTransitions, t.State, to); err != nil {
		return err
	}
	t.State = to
	t.Version++
	t.UpdatedAt = time.Now().UTC()
	return nil
}
