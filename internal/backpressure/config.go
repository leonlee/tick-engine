// Package backpressure provides queue depth tracking, hysteresis-based
// suppression decisions, and per-tenant threshold configuration for the
// tick-engine backpressure system.
package backpressure

import (
	"errors"
	"fmt"
	"time"
)

// BackpressureConfig holds system-wide backpressure settings.
type BackpressureConfig struct {
	PerTenantHighWater int           `koanf:"per_tenant_high_water"` // Default: 1000
	PerTenantLowWater  int           `koanf:"per_tenant_low_water"`  // Default: 500
	GlobalCeiling      int           `koanf:"global_ceiling"`        // Default: 10000
	MinHoldTime        time.Duration `koanf:"min_hold_time"`         // Default: 10s
}

// DefaultConfig returns the default backpressure configuration.
func DefaultConfig() BackpressureConfig {
	return BackpressureConfig{
		PerTenantHighWater: 1000,
		PerTenantLowWater:  500,
		GlobalCeiling:      10000,
		MinHoldTime:        10 * time.Second,
	}
}

// Validate checks configuration invariants:
//   - HighWater > LowWater > 0
//   - GlobalCeiling > 0
//   - MinHoldTime > 0
func (c BackpressureConfig) Validate() error {
	var errs []error

	if c.PerTenantHighWater <= 0 {
		errs = append(errs, fmt.Errorf("per_tenant_high_water must be > 0, got %d", c.PerTenantHighWater))
	}
	if c.PerTenantLowWater <= 0 {
		errs = append(errs, fmt.Errorf("per_tenant_low_water must be > 0, got %d", c.PerTenantLowWater))
	}
	if c.PerTenantHighWater > 0 && c.PerTenantLowWater > 0 && c.PerTenantHighWater <= c.PerTenantLowWater {
		errs = append(errs, fmt.Errorf("per_tenant_high_water (%d) must be > per_tenant_low_water (%d)", c.PerTenantHighWater, c.PerTenantLowWater))
	}
	if c.GlobalCeiling <= 0 {
		errs = append(errs, fmt.Errorf("global_ceiling must be > 0, got %d", c.GlobalCeiling))
	}
	if c.MinHoldTime <= 0 {
		errs = append(errs, fmt.Errorf("min_hold_time must be > 0, got %s", c.MinHoldTime))
	}

	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	return nil
}
