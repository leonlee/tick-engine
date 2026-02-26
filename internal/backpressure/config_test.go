package backpressure

import (
	"strings"
	"testing"
	"time"
)

func TestDefaultConfig(t *testing.T) {
	cfg := DefaultConfig()

	if cfg.PerTenantHighWater != 1000 {
		t.Errorf("PerTenantHighWater = %d, want 1000", cfg.PerTenantHighWater)
	}
	if cfg.PerTenantLowWater != 500 {
		t.Errorf("PerTenantLowWater = %d, want 500", cfg.PerTenantLowWater)
	}
	if cfg.GlobalCeiling != 10000 {
		t.Errorf("GlobalCeiling = %d, want 10000", cfg.GlobalCeiling)
	}
	if cfg.MinHoldTime != 10*time.Second {
		t.Errorf("MinHoldTime = %s, want 10s", cfg.MinHoldTime)
	}
}

func TestValidate_Valid(t *testing.T) {
	cfg := DefaultConfig()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected valid config, got error: %v", err)
	}
}

func TestValidate_HighWaterBelowLowWater(t *testing.T) {
	cfg := DefaultConfig()
	cfg.PerTenantHighWater = 100
	cfg.PerTenantLowWater = 500

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected error for HighWater < LowWater, got nil")
	}
	if !strings.Contains(err.Error(), "per_tenant_high_water") {
		t.Errorf("error = %q, want to mention per_tenant_high_water", err.Error())
	}
}

func TestValidate_HighWaterEqualLowWater(t *testing.T) {
	cfg := DefaultConfig()
	cfg.PerTenantHighWater = 500
	cfg.PerTenantLowWater = 500

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected error for HighWater == LowWater, got nil")
	}
}

func TestValidate_ZeroGlobalCeiling(t *testing.T) {
	cfg := DefaultConfig()
	cfg.GlobalCeiling = 0

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected error for zero GlobalCeiling, got nil")
	}
	if !strings.Contains(err.Error(), "global_ceiling") {
		t.Errorf("error = %q, want to mention global_ceiling", err.Error())
	}
}

func TestValidate_ZeroMinHoldTime(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MinHoldTime = 0

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected error for zero MinHoldTime, got nil")
	}
	if !strings.Contains(err.Error(), "min_hold_time") {
		t.Errorf("error = %q, want to mention min_hold_time", err.Error())
	}
}
