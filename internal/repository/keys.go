package repository

import (
	"fmt"
	"time"

	"github.com/oklog/ulid/v2"
)

// DedupeKey generates a deterministic key for occurrence deduplication.
// Format: "{schedule_id}:{unix_seconds}" ensures uniqueness per schedule per second.
// The UNIQUE constraint on occurrences.dedupe_key provides DB-level idempotency.
func DedupeKey(scheduleID ulid.ULID, scheduledTime time.Time) string {
	return fmt.Sprintf("%s:%d", scheduleID.String(), scheduledTime.Unix())
}

// JobIdempotencyKey generates the framework-level idempotency key for a job.
// Format: "job:{schedule_id}:{occurrence_id}" ties the job to its source occurrence.
// The UNIQUE INDEX on jobs(idempotency_key, schedule_id) prevents duplicate jobs.
func JobIdempotencyKey(scheduleID, occurrenceID ulid.ULID) string {
	return fmt.Sprintf("job:%s:%s", scheduleID.String(), occurrenceID.String())
}
