package repository

import (
	"testing"
	"time"
)

func TestEncodeCursor_RoundTrip(t *testing.T) {
	now := time.Date(2026, 2, 26, 10, 30, 0, 0, time.UTC)
	original := &PageCursor{
		ScheduledTime: now,
		JobID:         "01HXYZ1234567890ABCDEFGHJK",
	}

	encoded := EncodeCursor(original)
	if encoded == "" {
		t.Fatal("EncodeCursor returned empty string")
	}

	decoded, err := DecodeCursor(encoded)
	if err != nil {
		t.Fatalf("DecodeCursor() error = %v", err)
	}

	if !decoded.ScheduledTime.Equal(original.ScheduledTime) {
		t.Errorf("ScheduledTime = %v, want %v", decoded.ScheduledTime, original.ScheduledTime)
	}
	if decoded.JobID != original.JobID {
		t.Errorf("JobID = %q, want %q", decoded.JobID, original.JobID)
	}
}

func TestEncodeCursor_DifferentValues(t *testing.T) {
	tests := []struct {
		name   string
		cursor *PageCursor
	}{
		{
			name: "zero time",
			cursor: &PageCursor{
				ScheduledTime: time.Time{},
				JobID:         "01HXYZ0000000000000000000",
			},
		},
		{
			name: "far future",
			cursor: &PageCursor{
				ScheduledTime: time.Date(2099, 12, 31, 23, 59, 59, 0, time.UTC),
				JobID:         "01JZZZZZZZZZZZZZZZZZZZZZZZ",
			},
		},
		{
			name: "empty job id",
			cursor: &PageCursor{
				ScheduledTime: time.Now().UTC(),
				JobID:         "",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			encoded := EncodeCursor(tt.cursor)
			decoded, err := DecodeCursor(encoded)
			if err != nil {
				t.Fatalf("DecodeCursor() error = %v", err)
			}
			if !decoded.ScheduledTime.Equal(tt.cursor.ScheduledTime) {
				t.Errorf("ScheduledTime mismatch")
			}
			if decoded.JobID != tt.cursor.JobID {
				t.Errorf("JobID = %q, want %q", decoded.JobID, tt.cursor.JobID)
			}
		})
	}
}

func TestDecodeCursor_InvalidBase64(t *testing.T) {
	_, err := DecodeCursor("!!!not-valid-base64!!!")
	if err == nil {
		t.Fatal("DecodeCursor() expected error for invalid base64, got nil")
	}
	if got := err.Error(); got == "" {
		t.Error("expected non-empty error message")
	}
}

func TestDecodeCursor_InvalidJSON(t *testing.T) {
	// Valid base64 but invalid JSON payload.
	_, err := DecodeCursor("bm90LWpzb24") // "not-json" in base64
	if err == nil {
		t.Fatal("DecodeCursor() expected error for invalid JSON, got nil")
	}
	if got := err.Error(); got == "" {
		t.Error("expected non-empty error message")
	}
}

func TestDecodeCursor_EmptyString(t *testing.T) {
	// Empty string is valid base64 (decodes to empty bytes) but invalid JSON.
	_, err := DecodeCursor("")
	if err == nil {
		t.Fatal("DecodeCursor() expected error for empty string, got nil")
	}
}

func TestClampLimit(t *testing.T) {
	tests := []struct {
		name  string
		input int
		want  int
	}{
		{"zero defaults to 20", 0, 20},
		{"negative defaults to 20", -5, 20},
		{"within range unchanged", 50, 50},
		{"at lower bound", 1, 1},
		{"at upper bound", 100, 100},
		{"above max clamped to 100", 200, 100},
		{"default value", 20, 20},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := clampLimit(tt.input)
			if got != tt.want {
				t.Errorf("clampLimit(%d) = %d, want %d", tt.input, got, tt.want)
			}
		})
	}
}

// Note: ListJobs and GetJobByID are integration tests that require a real database.
// The cursor encode/decode and limit clamping logic above covers the pure unit-testable
// portions. Full query construction and execution are validated in integration tests.
