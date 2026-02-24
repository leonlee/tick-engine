package dispatch

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"time"
)

// RetryPolicy is the typed representation of ScheduleDefinition.RetryConfig JSONB.
type RetryPolicy struct {
	MaxAttempts   int    `json:"max_attempts"`    // Default: 3
	BaseDelayMs   int64  `json:"base_delay_ms"`   // Default: 1000 (1s)
	MaxDelayMs    int64  `json:"max_delay_ms"`    // Default: 60000 (60s)
	Jitter        string `json:"jitter"`          // "full" (default), "none"
	RetryWindowMs int64  `json:"retry_window_ms"` // 0 = no window limit
	FailureMode   string `json:"failure_mode"`    // "retry" (default), "fail_fast", "dead_letter"
}

// DefaultRetryPolicy returns the system default retry policy per CONTEXT.md:
// 3 max attempts, exponential backoff (base 1s, max 60s), full jitter, no window limit,
// retry_with_backoff failure mode.
func DefaultRetryPolicy() RetryPolicy {
	return RetryPolicy{
		MaxAttempts:   3,
		BaseDelayMs:   1000,
		MaxDelayMs:    60000,
		Jitter:        "full",
		RetryWindowMs: 0,
		FailureMode:   "retry",
	}
}

// ParseRetryPolicy parses RetryConfig JSONB into a typed RetryPolicy.
// Missing or invalid fields are filled with defaults. If the input is nil,
// empty, null, or invalid JSON, the full default policy is returned.
func ParseRetryPolicy(raw json.RawMessage) RetryPolicy {
	defaults := DefaultRetryPolicy()

	if len(raw) == 0 || string(raw) == "null" {
		return defaults
	}

	var policy RetryPolicy
	if err := json.Unmarshal(raw, &policy); err != nil {
		return defaults
	}

	// Fill zero/invalid values with defaults.
	if policy.MaxAttempts <= 0 {
		policy.MaxAttempts = defaults.MaxAttempts
	}
	if policy.BaseDelayMs <= 0 {
		policy.BaseDelayMs = defaults.BaseDelayMs
	}
	if policy.MaxDelayMs <= 0 {
		policy.MaxDelayMs = defaults.MaxDelayMs
	}
	if policy.Jitter == "" {
		policy.Jitter = defaults.Jitter
	}
	if policy.FailureMode == "" {
		policy.FailureMode = defaults.FailureMode
	}
	// RetryWindowMs == 0 is valid (no limit), so don't default it.

	return policy
}

// ComputeRetryDelay calculates the next retry delay using exponential backoff
// with full jitter. The formula is: random(0, min(maxDelay, baseDelay * 2^attempt)).
//
// Returns 0 for zero or negative baseDelay. Handles integer overflow by clamping
// to maxDelay.
func ComputeRetryDelay(attempt int, baseDelay, maxDelay time.Duration) time.Duration {
	if baseDelay <= 0 {
		return 0
	}

	// Exponential: baseDelay * 2^attempt
	// Guard against overflow: if attempt is large enough to overflow, clamp to maxDelay.
	exp := baseDelay
	for i := 0; i < attempt; i++ {
		exp *= 2
		if exp <= 0 || exp > maxDelay {
			// Overflow or exceeded max -- clamp.
			exp = maxDelay
			break
		}
	}

	if exp > maxDelay {
		exp = maxDelay
	}

	// Full jitter: uniform random in [0, exp).
	return time.Duration(rand.Int64N(int64(exp)))
}

// ShouldRetry determines if a job should be retried given its policy, current
// attempt count, creation time, current time, and the handler result.
//
// Returns (shouldRetry, deadLetterReason). When shouldRetry is false,
// deadLetterReason describes why the job should be dead-lettered.
func ShouldRetry(policy RetryPolicy, attempt int, jobCreatedAt time.Time, now time.Time, result Result) (bool, string) {
	// Check failure mode first.
	switch policy.FailureMode {
	case "fail_fast":
		return false, "fail_fast: job configured for immediate failure"
	case "dead_letter":
		return false, "dead_letter: job configured for direct dead-letter"
	}

	// For "retry" (retry_with_backoff) mode:

	// Check if handler marked the error as non-retryable.
	if !result.Retryable {
		return false, "non-retryable: handler indicated error is not retryable"
	}

	// Check max attempts.
	if attempt >= policy.MaxAttempts {
		return false, fmt.Sprintf("max attempts exhausted: %d/%d", attempt, policy.MaxAttempts)
	}

	// Check retry window (if configured).
	if policy.RetryWindowMs > 0 {
		windowEnd := jobCreatedAt.Add(time.Duration(policy.RetryWindowMs) * time.Millisecond)
		if now.After(windowEnd) || now.Equal(windowEnd) {
			return false, fmt.Sprintf("retry window expired: window was %dms from job creation", policy.RetryWindowMs)
		}
	}

	return true, ""
}
