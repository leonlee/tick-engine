package dispatch

import (
	"encoding/json"
	"testing"
	"time"
)

func TestDefaultRetryPolicy(t *testing.T) {
	p := DefaultRetryPolicy()

	if p.MaxAttempts != 3 {
		t.Errorf("MaxAttempts = %d, want 3", p.MaxAttempts)
	}
	if p.BaseDelayMs != 1000 {
		t.Errorf("BaseDelayMs = %d, want 1000", p.BaseDelayMs)
	}
	if p.MaxDelayMs != 60000 {
		t.Errorf("MaxDelayMs = %d, want 60000", p.MaxDelayMs)
	}
	if p.Jitter != "full" {
		t.Errorf("Jitter = %q, want %q", p.Jitter, "full")
	}
	if p.RetryWindowMs != 0 {
		t.Errorf("RetryWindowMs = %d, want 0", p.RetryWindowMs)
	}
	if p.FailureMode != "retry" {
		t.Errorf("FailureMode = %q, want %q", p.FailureMode, "retry")
	}
}

func TestParseRetryPolicy(t *testing.T) {
	defaults := DefaultRetryPolicy()

	tests := []struct {
		name string
		raw  json.RawMessage
		want RetryPolicy
	}{
		{
			name: "nil JSON returns defaults",
			raw:  nil,
			want: defaults,
		},
		{
			name: "empty JSON returns defaults",
			raw:  json.RawMessage(``),
			want: defaults,
		},
		{
			name: "null JSON returns defaults",
			raw:  json.RawMessage(`null`),
			want: defaults,
		},
		{
			name: "invalid JSON returns defaults",
			raw:  json.RawMessage(`{not valid json`),
			want: defaults,
		},
		{
			name: "complete JSON parses all fields",
			raw:  json.RawMessage(`{"max_attempts":5,"base_delay_ms":2000,"max_delay_ms":120000,"jitter":"none","retry_window_ms":300000,"failure_mode":"fail_fast"}`),
			want: RetryPolicy{
				MaxAttempts:   5,
				BaseDelayMs:   2000,
				MaxDelayMs:    120000,
				Jitter:        "none",
				RetryWindowMs: 300000,
				FailureMode:   "fail_fast",
			},
		},
		{
			name: "partial JSON fills defaults for missing fields",
			raw:  json.RawMessage(`{"max_attempts":10}`),
			want: RetryPolicy{
				MaxAttempts:   10,
				BaseDelayMs:   1000,
				MaxDelayMs:    60000,
				Jitter:        "full",
				RetryWindowMs: 0,
				FailureMode:   "retry",
			},
		},
		{
			name: "zero max_attempts gets default",
			raw:  json.RawMessage(`{"max_attempts":0}`),
			want: defaults,
		},
		{
			name: "negative base_delay gets default",
			raw:  json.RawMessage(`{"base_delay_ms":-100}`),
			want: defaults,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := ParseRetryPolicy(tt.raw)
			if got != tt.want {
				t.Errorf("ParseRetryPolicy() = %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestComputeRetryDelay(t *testing.T) {
	tests := []struct {
		name     string
		attempt  int
		base     time.Duration
		max      time.Duration
		wantMin  time.Duration
		wantMax  time.Duration // exclusive upper bound
	}{
		{
			name:    "attempt 0 with 1s base returns value in [0, 1s)",
			attempt: 0,
			base:    1 * time.Second,
			max:     60 * time.Second,
			wantMin: 0,
			wantMax: 1 * time.Second,
		},
		{
			name:    "attempt 3 with 1s base returns value in [0, min(60s, 8s)) = [0, 8s)",
			attempt: 3,
			base:    1 * time.Second,
			max:     60 * time.Second,
			wantMin: 0,
			wantMax: 8 * time.Second,
		},
		{
			name:    "large attempt number clamps to maxDelay",
			attempt: 100,
			base:    1 * time.Second,
			max:     60 * time.Second,
			wantMin: 0,
			wantMax: 60 * time.Second,
		},
		{
			name:    "zero base returns 0",
			attempt: 5,
			base:    0,
			max:     60 * time.Second,
			wantMin: 0,
			wantMax: 1, // exclusive: must be exactly 0
		},
		{
			name:    "negative base returns 0",
			attempt: 5,
			base:    -1 * time.Second,
			max:     60 * time.Second,
			wantMin: 0,
			wantMax: 1, // exclusive: must be exactly 0
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Run multiple times to verify randomness is within bounds.
			for i := 0; i < 100; i++ {
				got := ComputeRetryDelay(tt.attempt, tt.base, tt.max)
				if got < tt.wantMin || got >= tt.wantMax {
					t.Errorf("ComputeRetryDelay(%d, %v, %v) = %v, want in [%v, %v)",
						tt.attempt, tt.base, tt.max, got, tt.wantMin, tt.wantMax)
					break
				}
			}
		})
	}
}

func TestShouldRetry(t *testing.T) {
	now := time.Date(2026, 2, 24, 12, 0, 0, 0, time.UTC)
	jobCreated := now.Add(-10 * time.Minute) // created 10 min ago

	retryableResult := Result{Err: errForTest, Retryable: true}
	nonRetryableResult := Result{Err: errForTest, Retryable: false}

	tests := []struct {
		name             string
		policy           RetryPolicy
		attempt          int
		jobCreatedAt     time.Time
		now              time.Time
		result           Result
		wantRetry        bool
		wantReasonSubstr string // substring of dead-letter reason (empty if retry=true)
	}{
		{
			name: "retry_with_backoff: attempt < maxAttempts AND within window -> true",
			policy: RetryPolicy{
				MaxAttempts:   3,
				BaseDelayMs:   1000,
				MaxDelayMs:    60000,
				Jitter:        "full",
				RetryWindowMs: 0, // no window limit
				FailureMode:   "retry",
			},
			attempt:      1,
			jobCreatedAt: jobCreated,
			now:          now,
			result:       retryableResult,
			wantRetry:    true,
		},
		{
			name: "retry_with_backoff: attempt >= maxAttempts -> false",
			policy: RetryPolicy{
				MaxAttempts:   3,
				BaseDelayMs:   1000,
				MaxDelayMs:    60000,
				Jitter:        "full",
				RetryWindowMs: 0,
				FailureMode:   "retry",
			},
			attempt:          3,
			jobCreatedAt:     jobCreated,
			now:              now,
			result:           retryableResult,
			wantRetry:        false,
			wantReasonSubstr: "max attempts",
		},
		{
			name: "retry_with_backoff: within max attempts but past retry window -> false",
			policy: RetryPolicy{
				MaxAttempts:   10,
				BaseDelayMs:   1000,
				MaxDelayMs:    60000,
				Jitter:        "full",
				RetryWindowMs: 300000, // 5 min window
				FailureMode:   "retry",
			},
			attempt:          1,
			jobCreatedAt:     jobCreated, // created 10 min ago, window is 5 min
			now:              now,
			result:           retryableResult,
			wantRetry:        false,
			wantReasonSubstr: "retry window",
		},
		{
			name: "fail_fast: always returns false regardless of attempt count",
			policy: RetryPolicy{
				MaxAttempts:   10,
				BaseDelayMs:   1000,
				MaxDelayMs:    60000,
				Jitter:        "full",
				RetryWindowMs: 0,
				FailureMode:   "fail_fast",
			},
			attempt:          0,
			jobCreatedAt:     jobCreated,
			now:              now,
			result:           retryableResult,
			wantRetry:        false,
			wantReasonSubstr: "fail_fast",
		},
		{
			name: "dead_letter_only: always returns false regardless of attempt count",
			policy: RetryPolicy{
				MaxAttempts:   10,
				BaseDelayMs:   1000,
				MaxDelayMs:    60000,
				Jitter:        "full",
				RetryWindowMs: 0,
				FailureMode:   "dead_letter",
			},
			attempt:          0,
			jobCreatedAt:     jobCreated,
			now:              now,
			result:           retryableResult,
			wantRetry:        false,
			wantReasonSubstr: "dead_letter",
		},
		{
			name: "retry_with_backoff: result.Retryable == false -> false",
			policy: RetryPolicy{
				MaxAttempts:   3,
				BaseDelayMs:   1000,
				MaxDelayMs:    60000,
				Jitter:        "full",
				RetryWindowMs: 0,
				FailureMode:   "retry",
			},
			attempt:          0,
			jobCreatedAt:     jobCreated,
			now:              now,
			result:           nonRetryableResult,
			wantRetry:        false,
			wantReasonSubstr: "non-retryable",
		},
		{
			name: "retry_with_backoff: within retry window -> true",
			policy: RetryPolicy{
				MaxAttempts:   10,
				BaseDelayMs:   1000,
				MaxDelayMs:    60000,
				Jitter:        "full",
				RetryWindowMs: 900000, // 15 min window, job created 10 min ago
				FailureMode:   "retry",
			},
			attempt:      1,
			jobCreatedAt: jobCreated,
			now:          now,
			result:       retryableResult,
			wantRetry:    true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotRetry, gotReason := ShouldRetry(tt.policy, tt.attempt, tt.jobCreatedAt, tt.now, tt.result)
			if gotRetry != tt.wantRetry {
				t.Errorf("ShouldRetry() retry = %v, want %v (reason: %q)", gotRetry, tt.wantRetry, gotReason)
			}
			if !tt.wantRetry && tt.wantReasonSubstr != "" {
				if !containsSubstring(gotReason, tt.wantReasonSubstr) {
					t.Errorf("ShouldRetry() reason = %q, want substring %q", gotReason, tt.wantReasonSubstr)
				}
			}
		})
	}
}

// errForTest is a simple error value for test use.
var errForTest = errString("test error")

type errString string

func (e errString) Error() string { return string(e) }

func containsSubstring(s, substr string) bool {
	return len(s) >= len(substr) && searchSubstring(s, substr)
}

func searchSubstring(s, substr string) bool {
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}
