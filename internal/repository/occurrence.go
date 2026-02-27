package repository

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/oklog/ulid/v2"

	"github.com/tickengine/tick-engine/internal/domain"
	"github.com/tickengine/tick-engine/internal/partition"
)

// StaleFencingTokenError wraps partition.ErrStaleFencingToken with the current
// DB fencing token value for diagnostic logging.
type StaleFencingTokenError struct {
	CurrentToken int64
}

func (e *StaleFencingTokenError) Error() string {
	return partition.ErrStaleFencingToken.Error()
}

func (e *StaleFencingTokenError) Unwrap() error {
	return partition.ErrStaleFencingToken
}

// DueSchedule pairs a schedule definition with its runtime state for
// materialization processing. Returned by QueryDueSchedules.
type DueSchedule struct {
	Definition *domain.ScheduleDefinition
	State      *domain.ScheduleState
}

// OccurrenceRepository defines the data access interface for occurrence
// materialization. Methods suffixed with InTx accept a caller-provided
// transaction; QueryDueSchedules uses the pool directly.
type OccurrenceRepository interface {
	// InsertInTx inserts an occurrence within a transaction.
	// Uses ON CONFLICT (dedupe_key) DO NOTHING for idempotent inserts.
	// Returns (true, nil) if inserted, (false, nil) if duplicate (already exists).
	// The fencingToken is verified against partition_leases within the same
	// transaction; returns partition.ErrStaleFencingToken if stale.
	InsertInTx(ctx context.Context, tx pgx.Tx, occ *domain.Occurrence, fencingToken int64) (bool, error)

	// QueryDueSchedules returns schedule definitions and states for schedules
	// due for materialization in the given partition. Filters: state='active',
	// next_fire_time <= now, deleted_at IS NULL. Ordered by next_fire_time ASC.
	// Limited to batchSize results.
	QueryDueSchedules(ctx context.Context, partitionID int, now time.Time, batchSize int) ([]*DueSchedule, error)

	// AdvanceCheckpointInTx updates schedule_state's last_fire_time, next_fire_time,
	// and last_materialized_time within a transaction. Uses a JOIN against
	// partition_leases to verify the fencing token at the SQL level.
	// Returns partition.ErrStaleFencingToken if the token is stale.
	AdvanceCheckpointInTx(ctx context.Context, tx pgx.Tx, scheduleID string, partitionID int,
		lastFireTime time.Time, nextFireTime *time.Time, materializedAt time.Time, fencingToken int64) error
}

// pgxOccurrenceRepository implements OccurrenceRepository using pgx.
type pgxOccurrenceRepository struct {
	pool *pgxpool.Pool
}

// NewOccurrenceRepository creates a new pgx-based occurrence repository.
func NewOccurrenceRepository(pool *pgxpool.Pool) OccurrenceRepository {
	return &pgxOccurrenceRepository{pool: pool}
}

// InsertInTx inserts an occurrence within a transaction using ON CONFLICT DO NOTHING
// for idempotent deduplication via the dedupe_key UNIQUE constraint.
// The fencing token is verified against partition_leases within the same transaction.
// Returns partition.ErrStaleFencingToken if the token is stale.
func (r *pgxOccurrenceRepository) InsertInTx(ctx context.Context, tx pgx.Tx, occ *domain.Occurrence, fencingToken int64) (bool, error) {
	// Step 1: Verify fencing token within the transaction for atomic consistency.
	var valid bool
	err := tx.QueryRow(ctx,
		`SELECT EXISTS(SELECT 1 FROM partition_leases WHERE partition_id = $1 AND fencing_token = $2)`,
		occ.PartitionID, fencingToken,
	).Scan(&valid)
	if err != nil {
		return false, fmt.Errorf("verify fencing token: %w", err)
	}
	if !valid {
		// Fetch current DB fencing token for diagnostic logging.
		var currentToken int64
		tokenErr := tx.QueryRow(ctx,
			`SELECT fencing_token FROM partition_leases WHERE partition_id = $1`,
			occ.PartitionID,
		).Scan(&currentToken)
		if tokenErr != nil {
			// If we can't fetch the current token (e.g., lease row deleted),
			// fall back to the sentinel error -- the stale detection itself is correct.
			return false, partition.ErrStaleFencingToken
		}
		return false, &StaleFencingTokenError{CurrentToken: currentToken}
	}

	// Step 2: Insert occurrence with version column.
	tag, err := tx.Exec(ctx, `
		INSERT INTO occurrences (
			occurrence_id, schedule_id, tenant_id, scheduled_time,
			generation, state, dedupe_key, partition_id, version, created_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, NOW())
		ON CONFLICT (dedupe_key) DO NOTHING`,
		occ.ID.String(), occ.ScheduleID.String(), occ.TenantID.String(),
		occ.ScheduledTime, occ.Generation, string(occ.State),
		occ.DedupeKey, occ.PartitionID, occ.Version,
	)
	if err != nil {
		return false, fmt.Errorf("insert occurrence: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

// QueryDueSchedules returns schedules due for materialization in a partition.
// Joins schedule_definitions and schedule_states, filtering by partition_id,
// state='active', next_fire_time <= now, and non-deleted.
func (r *pgxOccurrenceRepository) QueryDueSchedules(ctx context.Context, partitionID int, now time.Time, batchSize int) ([]*DueSchedule, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT
			d.schedule_id, d.tenant_id, d.version, d.type, d.partition_id,
			d.cron_expr, d.interval_ms, d.timezone, d.start_at, d.end_at,
			d.misfire_policy, d.grace_window_ms, d.max_catchup,
			d.payload_template, d.handler_ref, d.idempotency_key_tpl,
			d.timeout_ms, d.retry_config, d.metadata, d.depends_on, d.labels,
			d.deleted_at, d.created_at, d.updated_at,
			s.partition_id, s.state, s.last_fire_time, s.next_fire_time,
			s.last_materialized_time, s.pause_reason, s.version,
			s.deleted_at, s.created_at, s.updated_at
		FROM schedule_definitions d
		JOIN schedule_states s ON d.schedule_id = s.schedule_id
		WHERE s.partition_id = $1
		  AND s.state = 'active'
		  AND s.next_fire_time <= $2
		  AND d.deleted_at IS NULL
		ORDER BY s.next_fire_time ASC
		LIMIT $3`,
		partitionID, now, batchSize,
	)
	if err != nil {
		return nil, fmt.Errorf("query due schedules: %w", err)
	}
	defer rows.Close()

	var results []*DueSchedule
	for rows.Next() {
		ds, err := scanDueScheduleRow(rows)
		if err != nil {
			return nil, fmt.Errorf("scan due schedule row: %w", err)
		}
		results = append(results, ds)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate due schedule rows: %w", err)
	}

	return results, nil
}

// AdvanceCheckpointInTx updates the schedule state checkpoint within a transaction.
// Sets last_fire_time, next_fire_time, last_materialized_time, and updated_at.
// Uses a JOIN against partition_leases to verify the fencing token at the SQL level.
// Returns partition.ErrStaleFencingToken if the token is stale.
func (r *pgxOccurrenceRepository) AdvanceCheckpointInTx(ctx context.Context, tx pgx.Tx, scheduleID string, partitionID int,
	lastFireTime time.Time, nextFireTime *time.Time, materializedAt time.Time, fencingToken int64) error {
	tag, err := tx.Exec(ctx, `
		UPDATE schedule_states ss
		SET last_fire_time = $1, next_fire_time = $2,
		    last_materialized_time = $3, updated_at = NOW()
		FROM partition_leases pl
		WHERE ss.schedule_id = $4 AND ss.partition_id = $5
		  AND pl.partition_id = $5 AND pl.fencing_token = $6`,
		lastFireTime, nextFireTime, materializedAt,
		scheduleID, partitionID, fencingToken,
	)
	if err != nil {
		return fmt.Errorf("advance checkpoint: %w", err)
	}
	if tag.RowsAffected() == 0 {
		// Fetch current DB fencing token for diagnostic logging.
		var currentToken int64
		tokenErr := tx.QueryRow(ctx,
			`SELECT fencing_token FROM partition_leases WHERE partition_id = $1`,
			partitionID,
		).Scan(&currentToken)
		if tokenErr != nil {
			return partition.ErrStaleFencingToken
		}
		return &StaleFencingTokenError{CurrentToken: currentToken}
	}
	return nil
}

// scanDueScheduleRow scans a single DueSchedule from a joined query row.
// Follows the established pattern from schedule.go for ULID parsing and JSONB unmarshaling.
func scanDueScheduleRow(rows pgx.Rows) (*DueSchedule, error) {
	var (
		def   domain.ScheduleDefinition
		state domain.ScheduleState

		scheduleIDStr string
		tenantIDStr   string
		dependsOnRaw  json.RawMessage
		labelsRaw     json.RawMessage

		stateStr string
	)

	err := rows.Scan(
		// schedule_definitions columns
		&scheduleIDStr, &tenantIDStr, &def.Version, &def.Type, &def.PartitionID,
		&def.CronExpr, &def.IntervalMs, &def.Timezone, &def.StartAt, &def.EndAt,
		&def.MisfirePolicy, &def.GraceWindowMs, &def.MaxCatchup,
		&def.PayloadTemplate, &def.HandlerRef, &def.IdempotencyKeyTpl,
		&def.TimeoutMs, &def.RetryConfig, &def.Metadata, &dependsOnRaw, &labelsRaw,
		&def.DeletedAt, &def.CreatedAt, &def.UpdatedAt,
		// schedule_states columns
		&state.PartitionID, &stateStr, &state.LastFireTime, &state.NextFireTime,
		&state.LastMaterializedTime, &state.PauseReason, &state.Version,
		&state.DeletedAt, &state.CreatedAt, &state.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}

	// Parse ULIDs from TEXT columns.
	def.ID, err = ulid.Parse(scheduleIDStr)
	if err != nil {
		return nil, fmt.Errorf("parse schedule_id: %w", err)
	}
	def.TenantID, err = ulid.Parse(tenantIDStr)
	if err != nil {
		return nil, fmt.Errorf("parse tenant_id: %w", err)
	}

	// Parse JSONB fields.
	def.DependsOn, err = parseDependsOn(dependsOnRaw)
	if err != nil {
		return nil, err
	}
	def.Labels, err = parseLabels(labelsRaw)
	if err != nil {
		return nil, err
	}

	// Set state fields.
	state.ScheduleID = def.ID
	state.TenantID = def.TenantID
	state.State = domain.State(stateStr)

	return &DueSchedule{
		Definition: &def,
		State:      &state,
	}, nil
}
