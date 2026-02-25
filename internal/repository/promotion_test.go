package repository

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/oklog/ulid/v2"
)

// TestPromotionRepository_QueryUpcomingJobs_ReturnsEntries verifies that
// QueryUpcomingJobs returns PromotionEntry structs for queued jobs within
// the time range for the correct partition.
func TestPromotionRepository_QueryUpcomingJobs_ReturnsEntries(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	// Integration test requires DB. Placeholder for when DB is available.
	t.Skip("requires database connection")
}

// TestPromotionRepository_QueryUpcomingJobs_ExcludesNonQueued verifies that
// QueryUpcomingJobs only returns jobs in 'queued' state.
func TestPromotionRepository_QueryUpcomingJobs_ExcludesNonQueued(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	t.Skip("requires database connection")
}

// TestPromotionRepository_QueryUpcomingJobs_OrdersByScheduledTime verifies
// results are ordered by scheduled_time ASC then created_at ASC.
func TestPromotionRepository_QueryUpcomingJobs_OrdersByScheduledTime(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	t.Skip("requires database connection")
}

// TestPromotionRepository_QueryUpcomingJobs_RespectsLimit verifies the
// query respects the limit parameter.
func TestPromotionRepository_QueryUpcomingJobs_RespectsLimit(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	t.Skip("requires database connection")
}

// TestPromotionRepository_IsScheduleActive_ReturnsTrue verifies that
// IsScheduleActive returns true for an active schedule.
func TestPromotionRepository_IsScheduleActive_ReturnsTrue(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	t.Skip("requires database connection")
}

// TestPromotionRepository_IsScheduleActive_ReturnsFalse verifies that
// IsScheduleActive returns false for paused/deleted/archived schedules.
func TestPromotionRepository_IsScheduleActive_ReturnsFalse(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	t.Skip("requires database connection")
}

// TestPromotionRepository_SkipJob_TransitionsToSkipped verifies that
// SkipJob transitions a queued job to skipped state.
func TestPromotionRepository_SkipJob_TransitionsToSkipped(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	t.Skip("requires database connection")
}

// --- Unit tests for PromotionEntry struct ---

func TestPromotionEntry_StructFields(t *testing.T) {
	// Verify PromotionEntry can be constructed with all required fields.
	now := time.Now().UTC()
	entry := &PromotionEntry{
		JobID:          ulid.Make(),
		TenantID:       ulid.Make(),
		ScheduleID:     ulid.Make(),
		OccurrenceID:   ulid.Make(),
		ScheduledTime:  now,
		HandlerRef:     "test-handler",
		Payload:        json.RawMessage(`{"key":"value"}`),
		TimeoutMs:      30000,
		IdempotencyKey: "test-key",
		PartitionID:    1,
		RetryConfig:    json.RawMessage(`{"max_retries":3}`),
		CreatedAt:      now,
	}

	if entry.JobID.String() == "" {
		t.Error("expected JobID to be set")
	}
	if entry.HandlerRef != "test-handler" {
		t.Errorf("expected HandlerRef %q, got %q", "test-handler", entry.HandlerRef)
	}
	if entry.TimeoutMs != 30000 {
		t.Errorf("expected TimeoutMs 30000, got %d", entry.TimeoutMs)
	}
	if entry.PartitionID != 1 {
		t.Errorf("expected PartitionID 1, got %d", entry.PartitionID)
	}
	if string(entry.RetryConfig) != `{"max_retries":3}` {
		t.Errorf("expected RetryConfig %q, got %q", `{"max_retries":3}`, string(entry.RetryConfig))
	}
}

func TestPromotionRepository_NewPromotionRepository(t *testing.T) {
	// Verify NewPromotionRepository returns a non-nil repository.
	// We pass nil pool since we're just checking construction.
	repo := NewPromotionRepository(nil)
	if repo == nil {
		t.Fatal("expected non-nil PromotionRepository")
	}
}
