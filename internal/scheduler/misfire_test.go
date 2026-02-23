package scheduler

import (
	"testing"
	"time"
)

func TestApplyMisfirePolicy_OnTime(t *testing.T) {
	// Occurrence within the grace window (age < 60s).
	// All policies should return ActionFire with policy "on_time".
	now := time.Date(2026, time.June, 15, 10, 0, 30, 0, time.UTC)
	scheduledTime := time.Date(2026, time.June, 15, 10, 0, 0, 0, time.UTC) // 30s ago

	policies := []string{"skip", "fire_now", "catch_up", "next_only", "clamp"}
	allMissed := []time.Time{scheduledTime}

	for _, policy := range policies {
		t.Run(policy, func(t *testing.T) {
			decision := ApplyMisfirePolicy(policy, 60000, scheduledTime, now, allMissed, 0)
			if decision.Action != ActionFire {
				t.Errorf("policy %q: expected ActionFire for on-time occurrence, got %d", policy, decision.Action)
			}
			if decision.Policy != "on_time" {
				t.Errorf("policy %q: expected policy 'on_time', got %q", policy, decision.Policy)
			}
		})
	}
}

func TestApplyMisfirePolicy_Skip(t *testing.T) {
	now := time.Date(2026, time.June, 15, 10, 5, 0, 0, time.UTC)
	scheduledTime := time.Date(2026, time.June, 15, 10, 0, 0, 0, time.UTC) // 5 min ago

	allMissed := []time.Time{scheduledTime}
	decision := ApplyMisfirePolicy("skip", 60000, scheduledTime, now, allMissed, 0)

	if decision.Action != ActionSkip {
		t.Errorf("expected ActionSkip for 'skip' policy, got %d", decision.Action)
	}
	if decision.Policy != "skip" {
		t.Errorf("expected policy 'skip', got %q", decision.Policy)
	}
}

func TestApplyMisfirePolicy_FireNow(t *testing.T) {
	now := time.Date(2026, time.June, 15, 10, 5, 0, 0, time.UTC)
	scheduledTime := time.Date(2026, time.June, 15, 10, 0, 0, 0, time.UTC) // 5 min ago

	allMissed := []time.Time{scheduledTime}
	decision := ApplyMisfirePolicy("fire_now", 60000, scheduledTime, now, allMissed, 0)

	if decision.Action != ActionFire {
		t.Errorf("expected ActionFire for 'fire_now' policy, got %d", decision.Action)
	}
	if decision.Policy != "fire_now" {
		t.Errorf("expected policy 'fire_now', got %q", decision.Policy)
	}
}

func TestApplyMisfirePolicy_CatchUp(t *testing.T) {
	// 5 missed occurrences with "catch_up" policy. ALL 5 return ActionFire.
	// All occurrences must be older than the 60s grace window.
	now := time.Date(2026, time.June, 15, 10, 10, 0, 0, time.UTC)
	allMissed := make([]time.Time, 5)
	for i := 0; i < 5; i++ {
		allMissed[i] = time.Date(2026, time.June, 15, 10, 0, 0, 0, time.UTC).Add(time.Duration(i) * time.Minute)
	}

	for i, missed := range allMissed {
		decision := ApplyMisfirePolicy("catch_up", 60000, missed, now, allMissed, i)
		if decision.Action != ActionFire {
			t.Errorf("occurrence %d: expected ActionFire for 'catch_up' policy, got %d", i, decision.Action)
		}
		if decision.Policy != "catch_up" {
			t.Errorf("occurrence %d: expected policy 'catch_up', got %q", i, decision.Policy)
		}
	}
}

func TestApplyMisfirePolicy_NextOnly(t *testing.T) {
	// 5 missed occurrences with "next_only" policy. ALL return ActionSkip.
	// next_only skips all missed; the NEXT scheduled occurrence will fire on time.
	now := time.Date(2026, time.June, 15, 10, 10, 0, 0, time.UTC)
	allMissed := make([]time.Time, 5)
	for i := 0; i < 5; i++ {
		allMissed[i] = time.Date(2026, time.June, 15, 10, 0, 0, 0, time.UTC).Add(time.Duration(i) * time.Minute)
	}

	for i, missed := range allMissed {
		decision := ApplyMisfirePolicy("next_only", 60000, missed, now, allMissed, i)
		if decision.Action != ActionSkip {
			t.Errorf("occurrence %d: expected ActionSkip for 'next_only' policy, got %d", i, decision.Action)
		}
		if decision.Policy != "next_only" {
			t.Errorf("occurrence %d: expected policy 'next_only', got %q", i, decision.Policy)
		}
	}
}

func TestApplyMisfirePolicy_Clamp(t *testing.T) {
	// 5 missed occurrences with "clamp" policy.
	// Only the LAST returns ActionFire, all others ActionSkip.
	now := time.Date(2026, time.June, 15, 10, 10, 0, 0, time.UTC)
	allMissed := make([]time.Time, 5)
	for i := 0; i < 5; i++ {
		allMissed[i] = time.Date(2026, time.June, 15, 10, 0, 0, 0, time.UTC).Add(time.Duration(i) * time.Minute)
	}

	for i, missed := range allMissed {
		decision := ApplyMisfirePolicy("clamp", 60000, missed, now, allMissed, i)
		if i < 4 {
			if decision.Action != ActionSkip {
				t.Errorf("occurrence %d: expected ActionSkip for 'clamp' policy (not last), got %d", i, decision.Action)
			}
		} else {
			if decision.Action != ActionFire {
				t.Errorf("occurrence %d: expected ActionFire for 'clamp' policy (last), got %d", i, decision.Action)
			}
		}
		if decision.Policy != "clamp" {
			t.Errorf("occurrence %d: expected policy 'clamp', got %q", i, decision.Policy)
		}
	}
}

func TestApplyMisfirePolicy_DefaultIsFireNow(t *testing.T) {
	now := time.Date(2026, time.June, 15, 10, 5, 0, 0, time.UTC)
	scheduledTime := time.Date(2026, time.June, 15, 10, 0, 0, 0, time.UTC)

	allMissed := []time.Time{scheduledTime}
	decision := ApplyMisfirePolicy("unknown_policy", 60000, scheduledTime, now, allMissed, 0)

	if decision.Action != ActionFire {
		t.Errorf("expected ActionFire for unknown/default policy, got %d", decision.Action)
	}
	if decision.Policy != "fire_now" {
		t.Errorf("expected policy 'fire_now' for default, got %q", decision.Policy)
	}
}

func TestApplyMisfirePolicy_CustomGraceWindow(t *testing.T) {
	// Custom grace window of 5 minutes (300000 ms).
	graceMs := int64(300000) // 5 minutes

	tests := []struct {
		name           string
		age            time.Duration
		expectedAction MisfireAction
		expectedPolicy string
	}{
		{
			name:           "3 minutes old is on-time",
			age:            3 * time.Minute,
			expectedAction: ActionFire,
			expectedPolicy: "on_time",
		},
		{
			name:           "6 minutes old is missed",
			age:            6 * time.Minute,
			expectedAction: ActionSkip,
			expectedPolicy: "skip",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			now := time.Date(2026, time.June, 15, 10, 0, 0, 0, time.UTC).Add(tt.age)
			scheduledTime := time.Date(2026, time.June, 15, 10, 0, 0, 0, time.UTC)
			allMissed := []time.Time{scheduledTime}

			decision := ApplyMisfirePolicy("skip", graceMs, scheduledTime, now, allMissed, 0)
			if decision.Action != tt.expectedAction {
				t.Errorf("expected action %d, got %d", tt.expectedAction, decision.Action)
			}
			if decision.Policy != tt.expectedPolicy {
				t.Errorf("expected policy %q, got %q", tt.expectedPolicy, decision.Policy)
			}
		})
	}
}
