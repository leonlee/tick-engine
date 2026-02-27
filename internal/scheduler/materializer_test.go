package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/tickengine/tick-engine/internal/backpressure"
	"github.com/tickengine/tick-engine/internal/domain"
	"github.com/tickengine/tick-engine/internal/partition"
	"github.com/tickengine/tick-engine/internal/repository"
)

// --- Mock implementations ---

type mockPartitionOwner struct {
	ownedPartitionsFn func() []partition.OwnedPartition
	fencingTokenFn    func(int) (int64, bool)
	onStaleTokenFn    func(int)
}

func (m *mockPartitionOwner) OwnedPartitions() []partition.OwnedPartition {
	if m.ownedPartitionsFn != nil {
		return m.ownedPartitionsFn()
	}
	return nil
}

func (m *mockPartitionOwner) FencingToken(partitionID int) (int64, bool) {
	if m.fencingTokenFn != nil {
		return m.fencingTokenFn(partitionID)
	}
	return 1, true
}

func (m *mockPartitionOwner) OnStaleToken(partitionID int) {
	if m.onStaleTokenFn != nil {
		m.onStaleTokenFn(partitionID)
	}
}

type mockScheduleQuerier struct {
	queryDueSchedulesFn func(ctx context.Context, partitionID int, now time.Time, batchSize int) ([]*repository.DueSchedule, error)
}

func (m *mockScheduleQuerier) QueryDueSchedules(ctx context.Context, partitionID int, now time.Time, batchSize int) ([]*repository.DueSchedule, error) {
	if m.queryDueSchedulesFn != nil {
		return m.queryDueSchedulesFn(ctx, partitionID, now, batchSize)
	}
	return nil, nil
}

type mockOccurrenceWriter struct {
	insertInTxFn            func(ctx context.Context, tx pgx.Tx, occ *domain.Occurrence, fencingToken int64) (bool, error)
	advanceCheckpointInTxFn func(ctx context.Context, tx pgx.Tx, scheduleID string, partitionID int,
		lastFireTime time.Time, nextFireTime *time.Time, materializedAt time.Time, fencingToken int64) error
}

func (m *mockOccurrenceWriter) InsertInTx(ctx context.Context, tx pgx.Tx, occ *domain.Occurrence, fencingToken int64) (bool, error) {
	if m.insertInTxFn != nil {
		return m.insertInTxFn(ctx, tx, occ, fencingToken)
	}
	return true, nil
}

func (m *mockOccurrenceWriter) AdvanceCheckpointInTx(ctx context.Context, tx pgx.Tx, scheduleID string, partitionID int,
	lastFireTime time.Time, nextFireTime *time.Time, materializedAt time.Time, fencingToken int64) error {
	if m.advanceCheckpointInTxFn != nil {
		return m.advanceCheckpointInTxFn(ctx, tx, scheduleID, partitionID, lastFireTime, nextFireTime, materializedAt, fencingToken)
	}
	return nil
}

type mockJobWriter struct {
	insertInTxFn func(ctx context.Context, tx pgx.Tx, job *domain.Job) (bool, error)
}

func (m *mockJobWriter) InsertInTx(ctx context.Context, tx pgx.Tx, job *domain.Job) (bool, error) {
	if m.insertInTxFn != nil {
		return m.insertInTxFn(ctx, tx, job)
	}
	return true, nil
}

type mockTxBeginner struct {
	beginFn func(ctx context.Context) (pgx.Tx, error)
}

func (m *mockTxBeginner) Begin(ctx context.Context) (pgx.Tx, error) {
	if m.beginFn != nil {
		return m.beginFn(ctx)
	}
	return &mockTx{}, nil
}

// mockTx implements pgx.Tx with no-op methods. The materializer tests
// use mock repositories that ignore the tx parameter, so most methods
// are stubs. Exec is implemented to support archiveScheduleInTx.
type mockTx struct {
	execFn func(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
}

func (t *mockTx) Begin(ctx context.Context) (pgx.Tx, error) {
	return &mockTx{execFn: t.execFn}, nil
}
func (t *mockTx) Commit(ctx context.Context) error   { return nil }
func (t *mockTx) Rollback(ctx context.Context) error  { return nil }
func (t *mockTx) CopyFrom(ctx context.Context, tableName pgx.Identifier, columnNames []string, rowSrc pgx.CopyFromSource) (int64, error) {
	return 0, nil
}
func (t *mockTx) SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults { return nil }
func (t *mockTx) LargeObjects() pgx.LargeObjects                               { return pgx.LargeObjects{} }
func (t *mockTx) Prepare(ctx context.Context, name, sql string) (*pgconn.StatementDescription, error) {
	return nil, nil
}
func (t *mockTx) Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error) {
	if t.execFn != nil {
		return t.execFn(ctx, sql, arguments...)
	}
	return pgconn.NewCommandTag("UPDATE 1"), nil
}
func (t *mockTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	return nil, nil
}
func (t *mockTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row { return nil }
func (t *mockTx) Conn() *pgx.Conn                                               { return nil }

// --- Helper ---

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelWarn}))
}

func defaultConfig() MaterializerConfig {
	return MaterializerConfig{
		TickSize:         100 * time.Millisecond,
		BatchSize:        100,
		DefaultGraceMs:   60000,
		MaxCatchupWindow: 24 * time.Hour,
	}
}

func makeCronSchedule(cronExpr string, lastFireTime *time.Time) (*domain.ScheduleDefinition, *domain.ScheduleState) {
	schedID := domain.NewID()
	tenantID := domain.NewID()
	tz := "UTC"

	def := &domain.ScheduleDefinition{
		ID:          schedID,
		TenantID:    tenantID,
		Version:     1,
		Type:        "cron",
		PartitionID: 1,
		CronExpr:    &cronExpr,
		Timezone:    tz,
		MisfirePolicy:   "fire_now",
		PayloadTemplate: json.RawMessage(`{"key":"value"}`),
		TimeoutMs:       30000,
		CreatedAt:       time.Now().UTC().Add(-1 * time.Hour),
	}
	state := &domain.ScheduleState{
		ScheduleID:  schedID,
		TenantID:    tenantID,
		PartitionID: 1,
		State:       domain.ScheduleStateActive,
		LastFireTime: lastFireTime,
		Version:     1,
	}
	return def, state
}

// --- Tests ---

func TestMaterializer_NoOwnedPartitions(t *testing.T) {
	var queryCalled bool
	querier := &mockScheduleQuerier{
		queryDueSchedulesFn: func(_ context.Context, _ int, _ time.Time, _ int) ([]*repository.DueSchedule, error) {
			queryCalled = true
			return nil, nil
		},
	}

	m := NewMaterializer(defaultConfig(),
		&mockPartitionOwner{
			ownedPartitionsFn: func() []partition.OwnedPartition { return nil },
		},
		querier,
		&mockOccurrenceWriter{},
		&mockJobWriter{},
		&mockTxBeginner{},
		nil, // no dispatcher in tests
		nil, // no notifier in tests
		nil, // no bpChecker in tests
		nil, // no depthTracker in tests
		testLogger(),
	)

	// Call tick directly to test.
	m.tick(context.Background())

	if queryCalled {
		t.Error("expected no queries when no partitions are owned")
	}
}

func TestMaterializer_NoDueSchedules(t *testing.T) {
	var queryCount int32
	querier := &mockScheduleQuerier{
		queryDueSchedulesFn: func(_ context.Context, _ int, _ time.Time, _ int) ([]*repository.DueSchedule, error) {
			atomic.AddInt32(&queryCount, 1)
			return nil, nil
		},
	}

	var occInserted bool
	occWriter := &mockOccurrenceWriter{
		insertInTxFn: func(_ context.Context, _ pgx.Tx, _ *domain.Occurrence, _ int64) (bool, error) {
			occInserted = true
			return true, nil
		},
	}

	m := NewMaterializer(defaultConfig(),
		&mockPartitionOwner{
			ownedPartitionsFn: func() []partition.OwnedPartition {
				return []partition.OwnedPartition{
					{PartitionID: 1, FencingToken: 100},
					{PartitionID: 2, FencingToken: 200},
				}
			},
		},
		querier,
		occWriter,
		&mockJobWriter{},
		&mockTxBeginner{},
		nil, // no dispatcher in tests
		nil, // no notifier in tests
		nil, // no bpChecker in tests
		nil, // no depthTracker in tests
		testLogger(),
	)

	m.tick(context.Background())

	if got := atomic.LoadInt32(&queryCount); got != 2 {
		t.Errorf("expected 2 queries (one per partition), got %d", got)
	}
	if occInserted {
		t.Error("expected no occurrence inserts when no schedules are due")
	}
}

func TestMaterializer_BasicCronMaterialization(t *testing.T) {
	now := time.Now().UTC()
	lastFire := now.Add(-90 * time.Second) // Within default grace window
	def, state := makeCronSchedule("* * * * *", &lastFire) // Every minute

	// Make next_fire_time due.
	nft := now.Add(-30 * time.Second)
	state.NextFireTime = &nft

	var occInserted *domain.Occurrence
	var jobInserted *domain.Job
	var checkpointAdvanced bool

	querier := &mockScheduleQuerier{
		queryDueSchedulesFn: func(_ context.Context, _ int, _ time.Time, _ int) ([]*repository.DueSchedule, error) {
			return []*repository.DueSchedule{
				{Definition: def, State: state},
			}, nil
		},
	}

	occWriter := &mockOccurrenceWriter{
		insertInTxFn: func(_ context.Context, _ pgx.Tx, occ *domain.Occurrence, _ int64) (bool, error) {
			occInserted = occ
			return true, nil
		},
		advanceCheckpointInTxFn: func(_ context.Context, _ pgx.Tx, _ string, _ int, _ time.Time, _ *time.Time, _ time.Time, _ int64) error {
			checkpointAdvanced = true
			return nil
		},
	}

	jobWriter := &mockJobWriter{
		insertInTxFn: func(_ context.Context, _ pgx.Tx, job *domain.Job) (bool, error) {
			jobInserted = job
			return true, nil
		},
	}

	m := NewMaterializer(defaultConfig(),
		&mockPartitionOwner{
			ownedPartitionsFn: func() []partition.OwnedPartition {
				return []partition.OwnedPartition{{PartitionID: 1, FencingToken: 100}}
			},
		},
		querier,
		occWriter,
		jobWriter,
		&mockTxBeginner{},
		nil, // no dispatcher in tests
		nil, // no notifier in tests
		nil, // no bpChecker in tests
		nil, // no depthTracker in tests
		testLogger(),
	)

	m.tick(context.Background())

	if occInserted == nil {
		t.Fatal("expected occurrence to be inserted")
	}
	if occInserted.ScheduleID != def.ID {
		t.Errorf("occurrence schedule_id mismatch: got %s, want %s", occInserted.ScheduleID, def.ID)
	}
	if occInserted.TenantID != def.TenantID {
		t.Errorf("occurrence tenant_id mismatch: got %s, want %s", occInserted.TenantID, def.TenantID)
	}
	if occInserted.State != domain.OccurrenceStateFired {
		t.Errorf("occurrence state mismatch: got %s, want %s", occInserted.State, domain.OccurrenceStateFired)
	}

	if jobInserted == nil {
		t.Fatal("expected job to be inserted")
	}
	if jobInserted.State != domain.JobStateQueued {
		t.Errorf("job state mismatch: got %s, want %s", jobInserted.State, domain.JobStateQueued)
	}
	if jobInserted.IdempotencyKey == "" {
		t.Error("expected job idempotency key to be set")
	}

	if !checkpointAdvanced {
		t.Error("expected checkpoint to be advanced")
	}
}

func TestMaterializer_MisfireSkip(t *testing.T) {
	now := time.Now().UTC()
	// Use an hourly cron so we get exactly 1 occurrence that is clearly outside
	// the 60s grace window (2 hours ago -> 1 hour ago occurrence).
	lastFire := now.Add(-2 * time.Hour)
	def, state := makeCronSchedule("0 * * * *", &lastFire)
	def.MisfirePolicy = "skip"

	nft := now.Add(-1 * time.Hour)
	state.NextFireTime = &nft

	var occurrences []*domain.Occurrence
	var jobCreated bool

	querier := &mockScheduleQuerier{
		queryDueSchedulesFn: func(_ context.Context, _ int, _ time.Time, _ int) ([]*repository.DueSchedule, error) {
			return []*repository.DueSchedule{
				{Definition: def, State: state},
			}, nil
		},
	}

	occWriter := &mockOccurrenceWriter{
		insertInTxFn: func(_ context.Context, _ pgx.Tx, occ *domain.Occurrence, _ int64) (bool, error) {
			occurrences = append(occurrences, occ)
			return true, nil
		},
	}

	jobWriter := &mockJobWriter{
		insertInTxFn: func(_ context.Context, _ pgx.Tx, _ *domain.Job) (bool, error) {
			jobCreated = true
			return true, nil
		},
	}

	m := NewMaterializer(defaultConfig(),
		&mockPartitionOwner{
			ownedPartitionsFn: func() []partition.OwnedPartition {
				return []partition.OwnedPartition{{PartitionID: 1, FencingToken: 100}}
			},
		},
		querier,
		occWriter,
		jobWriter,
		&mockTxBeginner{},
		nil, // no dispatcher in tests
		nil, // no notifier in tests
		nil, // no bpChecker in tests
		nil, // no depthTracker in tests
		testLogger(),
	)

	m.tick(context.Background())

	if len(occurrences) == 0 {
		t.Fatal("expected at least one occurrence to be inserted")
	}

	// All occurrences should be skipped since they are outside the grace window.
	for _, occ := range occurrences {
		if occ.State != domain.OccurrenceStateSkippedMisfire {
			t.Errorf("expected occurrence state skipped_misfire, got %s", occ.State)
		}
	}
	if jobCreated {
		t.Error("expected NO job to be created for skip policy")
	}
}

func TestMaterializer_MisfireClamp(t *testing.T) {
	now := time.Now().UTC()
	// Set last fire time far enough that 3 occurrences are missed (every minute cron).
	lastFire := now.Add(-4 * time.Minute)
	def, state := makeCronSchedule("* * * * *", &lastFire)
	def.MisfirePolicy = "clamp"

	nft := now.Add(-3 * time.Minute)
	state.NextFireTime = &nft

	var occurrences []*domain.Occurrence
	var jobs []*domain.Job

	querier := &mockScheduleQuerier{
		queryDueSchedulesFn: func(_ context.Context, _ int, _ time.Time, _ int) ([]*repository.DueSchedule, error) {
			return []*repository.DueSchedule{
				{Definition: def, State: state},
			}, nil
		},
	}

	occWriter := &mockOccurrenceWriter{
		insertInTxFn: func(_ context.Context, _ pgx.Tx, occ *domain.Occurrence, _ int64) (bool, error) {
			occurrences = append(occurrences, occ)
			return true, nil
		},
	}

	jobWriter := &mockJobWriter{
		insertInTxFn: func(_ context.Context, _ pgx.Tx, job *domain.Job) (bool, error) {
			jobs = append(jobs, job)
			return true, nil
		},
	}

	m := NewMaterializer(defaultConfig(),
		&mockPartitionOwner{
			ownedPartitionsFn: func() []partition.OwnedPartition {
				return []partition.OwnedPartition{{PartitionID: 1, FencingToken: 100}}
			},
		},
		querier,
		occWriter,
		jobWriter,
		&mockTxBeginner{},
		nil, // no dispatcher in tests
		nil, // no notifier in tests
		nil, // no bpChecker in tests
		nil, // no depthTracker in tests
		testLogger(),
	)

	m.tick(context.Background())

	if len(occurrences) < 2 {
		t.Fatalf("expected at least 2 occurrences for clamp (skipped + fired), got %d", len(occurrences))
	}

	// Count states.
	var firedCount, skippedCount int
	for _, occ := range occurrences {
		switch occ.State {
		case domain.OccurrenceStateFired:
			firedCount++
		case domain.OccurrenceStateClamped:
			skippedCount++
		}
	}

	if firedCount != 1 {
		t.Errorf("expected exactly 1 fired occurrence (clamp fires only the last), got %d", firedCount)
	}
	if skippedCount < 1 {
		t.Errorf("expected at least 1 clamped occurrence, got %d", skippedCount)
	}
	if len(jobs) != 1 {
		t.Errorf("expected exactly 1 job (clamp fires only the last), got %d", len(jobs))
	}
}

func TestMaterializer_DuplicateOccurrence(t *testing.T) {
	now := time.Now().UTC()
	lastFire := now.Add(-90 * time.Second)
	def, state := makeCronSchedule("* * * * *", &lastFire)

	nft := now.Add(-30 * time.Second)
	state.NextFireTime = &nft

	var jobCreated bool

	querier := &mockScheduleQuerier{
		queryDueSchedulesFn: func(_ context.Context, _ int, _ time.Time, _ int) ([]*repository.DueSchedule, error) {
			return []*repository.DueSchedule{
				{Definition: def, State: state},
			}, nil
		},
	}

	occWriter := &mockOccurrenceWriter{
		insertInTxFn: func(_ context.Context, _ pgx.Tx, _ *domain.Occurrence, _ int64) (bool, error) {
			// Return false to indicate duplicate.
			return false, nil
		},
	}

	jobWriter := &mockJobWriter{
		insertInTxFn: func(_ context.Context, _ pgx.Tx, _ *domain.Job) (bool, error) {
			jobCreated = true
			return true, nil
		},
	}

	m := NewMaterializer(defaultConfig(),
		&mockPartitionOwner{
			ownedPartitionsFn: func() []partition.OwnedPartition {
				return []partition.OwnedPartition{{PartitionID: 1, FencingToken: 100}}
			},
		},
		querier,
		occWriter,
		jobWriter,
		&mockTxBeginner{},
		nil, // no dispatcher in tests
		nil, // no notifier in tests
		nil, // no bpChecker in tests
		nil, // no depthTracker in tests
		testLogger(),
	)

	m.tick(context.Background())

	if jobCreated {
		t.Error("expected NO job to be created for duplicate occurrence")
	}
}

func TestMaterializer_OneTimeCompletion(t *testing.T) {
	now := time.Now().UTC()
	schedID := domain.NewID()
	tenantID := domain.NewID()
	startAt := now.Add(-30 * time.Second)
	tz := "UTC"

	def := &domain.ScheduleDefinition{
		ID:              schedID,
		TenantID:        tenantID,
		Version:         1,
		Type:            "one_time",
		PartitionID:     1,
		Timezone:        tz,
		StartAt:         &startAt,
		MisfirePolicy:   "fire_now",
		PayloadTemplate: json.RawMessage(`{}`),
		TimeoutMs:       30000,
		CreatedAt:       now.Add(-1 * time.Hour),
	}
	state := &domain.ScheduleState{
		ScheduleID:   schedID,
		TenantID:     tenantID,
		PartitionID:  1,
		State:        domain.ScheduleStateActive,
		LastFireTime: nil, // Not yet fired.
		Version:      1,
	}

	var archiveSQL string
	mTx := &mockTx{
		execFn: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
			archiveSQL = sql
			return pgconn.NewCommandTag("UPDATE 1"), nil
		},
	}

	querier := &mockScheduleQuerier{
		queryDueSchedulesFn: func(_ context.Context, _ int, _ time.Time, _ int) ([]*repository.DueSchedule, error) {
			return []*repository.DueSchedule{
				{Definition: def, State: state},
			}, nil
		},
	}

	var checkpointNextFire *time.Time
	occWriter := &mockOccurrenceWriter{
		insertInTxFn: func(_ context.Context, _ pgx.Tx, _ *domain.Occurrence, _ int64) (bool, error) {
			return true, nil
		},
		advanceCheckpointInTxFn: func(_ context.Context, _ pgx.Tx, _ string, _ int, _ time.Time, nextFire *time.Time, _ time.Time, _ int64) error {
			checkpointNextFire = nextFire
			return nil
		},
	}

	m := NewMaterializer(defaultConfig(),
		&mockPartitionOwner{
			ownedPartitionsFn: func() []partition.OwnedPartition {
				return []partition.OwnedPartition{{PartitionID: 1, FencingToken: 100}}
			},
		},
		querier,
		occWriter,
		&mockJobWriter{},
		&mockTxBeginner{beginFn: func(_ context.Context) (pgx.Tx, error) { return mTx, nil }},
		nil, // no dispatcher in tests
		nil, // no notifier in tests
		nil, // no bpChecker in tests
		nil, // no depthTracker in tests
		testLogger(),
	)

	m.tick(context.Background())

	// Verify archive was called.
	if archiveSQL == "" {
		t.Error("expected archive SQL to be executed for one-time schedule")
	}
	if checkpointNextFire != nil {
		t.Error("expected next_fire_time to be nil after one-time completion")
	}
}

func TestMaterializer_StalePartition(t *testing.T) {
	var queryCalled bool

	querier := &mockScheduleQuerier{
		queryDueSchedulesFn: func(_ context.Context, _ int, _ time.Time, _ int) ([]*repository.DueSchedule, error) {
			queryCalled = true
			return nil, nil
		},
	}

	m := NewMaterializer(defaultConfig(),
		&mockPartitionOwner{
			ownedPartitionsFn: func() []partition.OwnedPartition {
				return []partition.OwnedPartition{{PartitionID: 1, FencingToken: 100}}
			},
			fencingTokenFn: func(_ int) (int64, bool) {
				// Return false -- partition no longer owned.
				return 0, false
			},
		},
		querier,
		&mockOccurrenceWriter{},
		&mockJobWriter{},
		&mockTxBeginner{},
		nil, // no dispatcher in tests
		nil, // no notifier in tests
		nil, // no bpChecker in tests
		nil, // no depthTracker in tests
		testLogger(),
	)

	m.tick(context.Background())

	if queryCalled {
		t.Error("expected no queries when fencing token is stale")
	}
}

func TestMaterializer_StopCleanly(t *testing.T) {
	m := NewMaterializer(
		MaterializerConfig{
			TickSize:         50 * time.Millisecond,
			BatchSize:        100,
			DefaultGraceMs:   60000,
			MaxCatchupWindow: 24 * time.Hour,
		},
		&mockPartitionOwner{
			ownedPartitionsFn: func() []partition.OwnedPartition { return nil },
		},
		&mockScheduleQuerier{},
		&mockOccurrenceWriter{},
		&mockJobWriter{},
		&mockTxBeginner{},
		nil, // no dispatcher in tests
		nil, // no notifier in tests
		nil, // no bpChecker in tests
		nil, // no depthTracker in tests
		testLogger(),
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- m.Run(ctx)
	}()

	// Let it run a few ticks.
	time.Sleep(200 * time.Millisecond)

	// Stop should complete without hanging.
	done := make(chan struct{})
	go func() {
		m.Stop()
		close(done)
	}()

	select {
	case <-done:
		// Success: Stop completed.
	case <-time.After(2 * time.Second):
		t.Fatal("Stop() did not return within 2 seconds -- possible deadlock")
	}
}

func TestMaterializer_StructuredMisfireLogging(t *testing.T) {
	// Verify that catch_up policy produces caught_up state occurrences.
	// Use an hourly cron so all occurrences are clearly outside the 60s grace window.
	now := time.Now().UTC()
	lastFire := now.Add(-3 * time.Hour)
	def, state := makeCronSchedule("0 * * * *", &lastFire)
	def.MisfirePolicy = "catch_up"

	nft := now.Add(-2 * time.Hour)
	state.NextFireTime = &nft

	var occurrences []*domain.Occurrence

	querier := &mockScheduleQuerier{
		queryDueSchedulesFn: func(_ context.Context, _ int, _ time.Time, _ int) ([]*repository.DueSchedule, error) {
			return []*repository.DueSchedule{
				{Definition: def, State: state},
			}, nil
		},
	}

	occWriter := &mockOccurrenceWriter{
		insertInTxFn: func(_ context.Context, _ pgx.Tx, occ *domain.Occurrence, _ int64) (bool, error) {
			occurrences = append(occurrences, occ)
			return true, nil
		},
	}

	m := NewMaterializer(defaultConfig(),
		&mockPartitionOwner{
			ownedPartitionsFn: func() []partition.OwnedPartition {
				return []partition.OwnedPartition{{PartitionID: 1, FencingToken: 100}}
			},
		},
		querier,
		occWriter,
		&mockJobWriter{},
		&mockTxBeginner{},
		nil, // no dispatcher in tests
		nil, // no notifier in tests
		nil, // no bpChecker in tests
		nil, // no depthTracker in tests
		testLogger(),
	)

	m.tick(context.Background())

	// With catch_up policy, all missed occurrences outside grace should be caught_up.
	if len(occurrences) == 0 {
		t.Fatal("expected at least 1 occurrence for catch_up policy")
	}

	for _, occ := range occurrences {
		if occ.State != domain.OccurrenceStateCaughtUp {
			t.Errorf("expected catch_up occurrence state caught_up, got %s", occ.State)
		}
	}
}

func TestMaterializer_BuildJobSetsHandlerRef(t *testing.T) {
	now := time.Now().UTC()
	lastFire := now.Add(-90 * time.Second)
	def, state := makeCronSchedule("* * * * *", &lastFire)
	def.HandlerRef = "my-handler" // Set HandlerRef on the schedule definition.

	nft := now.Add(-30 * time.Second)
	state.NextFireTime = &nft

	var jobInserted *domain.Job

	querier := &mockScheduleQuerier{
		queryDueSchedulesFn: func(_ context.Context, _ int, _ time.Time, _ int) ([]*repository.DueSchedule, error) {
			return []*repository.DueSchedule{
				{Definition: def, State: state},
			}, nil
		},
	}

	occWriter := &mockOccurrenceWriter{
		insertInTxFn: func(_ context.Context, _ pgx.Tx, _ *domain.Occurrence, _ int64) (bool, error) {
			return true, nil
		},
	}

	jobWriter := &mockJobWriter{
		insertInTxFn: func(_ context.Context, _ pgx.Tx, job *domain.Job) (bool, error) {
			jobInserted = job
			return true, nil
		},
	}

	m := NewMaterializer(defaultConfig(),
		&mockPartitionOwner{
			ownedPartitionsFn: func() []partition.OwnedPartition {
				return []partition.OwnedPartition{{PartitionID: 1, FencingToken: 100}}
			},
		},
		querier,
		occWriter,
		jobWriter,
		&mockTxBeginner{},
		nil, // no dispatcher
		nil, // no notifier
		nil, // no bpChecker
		nil, // no depthTracker
		testLogger(),
	)

	m.tick(context.Background())

	if jobInserted == nil {
		t.Fatal("expected job to be inserted")
	}
	if jobInserted.HandlerRef != "my-handler" {
		t.Errorf("expected job HandlerRef %q, got %q", "my-handler", jobInserted.HandlerRef)
	}
}

// --- Backpressure tests ---

// mockBPChecker implements backpressure.QueueDepthChecker for testing.
type mockBPChecker struct {
	suppress bool
	depth    int
}

func (m *mockBPChecker) ShouldSuppress(tenantID string) (bool, int) {
	return m.suppress, m.depth
}

func TestProcessSchedule_BackpressureSuppresses(t *testing.T) {
	now := time.Now().UTC()
	lastFire := now.Add(-90 * time.Second)
	def, state := makeCronSchedule("* * * * *", &lastFire)

	nft := now.Add(-30 * time.Second)
	state.NextFireTime = &nft

	var jobCreated bool

	querier := &mockScheduleQuerier{
		queryDueSchedulesFn: func(_ context.Context, _ int, _ time.Time, _ int) ([]*repository.DueSchedule, error) {
			return []*repository.DueSchedule{
				{Definition: def, State: state},
			}, nil
		},
	}

	jobWriter := &mockJobWriter{
		insertInTxFn: func(_ context.Context, _ pgx.Tx, _ *domain.Job) (bool, error) {
			jobCreated = true
			return true, nil
		},
	}

	bpChecker := &mockBPChecker{suppress: true, depth: 1500}

	m := NewMaterializer(defaultConfig(),
		&mockPartitionOwner{
			ownedPartitionsFn: func() []partition.OwnedPartition {
				return []partition.OwnedPartition{{PartitionID: 1, FencingToken: 100}}
			},
		},
		querier,
		&mockOccurrenceWriter{},
		jobWriter,
		&mockTxBeginner{},
		nil, // no dispatcher
		nil, // no notifier
		bpChecker,
		nil, // no depthTracker
		testLogger(),
	)

	m.tick(context.Background())

	if jobCreated {
		t.Error("expected NO job to be created when backpressure suppresses")
	}
}

func TestProcessSchedule_BackpressureAllows(t *testing.T) {
	now := time.Now().UTC()
	lastFire := now.Add(-90 * time.Second)
	def, state := makeCronSchedule("* * * * *", &lastFire)

	nft := now.Add(-30 * time.Second)
	state.NextFireTime = &nft

	var jobCreated bool

	querier := &mockScheduleQuerier{
		queryDueSchedulesFn: func(_ context.Context, _ int, _ time.Time, _ int) ([]*repository.DueSchedule, error) {
			return []*repository.DueSchedule{
				{Definition: def, State: state},
			}, nil
		},
	}

	jobWriter := &mockJobWriter{
		insertInTxFn: func(_ context.Context, _ pgx.Tx, _ *domain.Job) (bool, error) {
			jobCreated = true
			return true, nil
		},
	}

	bpChecker := &mockBPChecker{suppress: false, depth: 200}

	m := NewMaterializer(defaultConfig(),
		&mockPartitionOwner{
			ownedPartitionsFn: func() []partition.OwnedPartition {
				return []partition.OwnedPartition{{PartitionID: 1, FencingToken: 100}}
			},
		},
		querier,
		&mockOccurrenceWriter{},
		jobWriter,
		&mockTxBeginner{},
		nil, // no dispatcher
		nil, // no notifier
		bpChecker,
		nil, // no depthTracker
		testLogger(),
	)

	m.tick(context.Background())

	if !jobCreated {
		t.Error("expected job to be created when backpressure allows")
	}
}

func TestProcessSchedule_DepthTrackerUsed(t *testing.T) {
	now := time.Now().UTC()
	lastFire := now.Add(-90 * time.Second)
	def, state := makeCronSchedule("* * * * *", &lastFire)

	querier := &mockScheduleQuerier{
		queryDueSchedulesFn: func(_ context.Context, _ int, _ time.Time, _ int) ([]*repository.DueSchedule, error) {
			return []*repository.DueSchedule{
				{Definition: def, State: state},
			}, nil
		},
	}

	tracker := backpressure.NewQueueDepthTracker()

	m := NewMaterializer(defaultConfig(),
		&mockPartitionOwner{
			ownedPartitionsFn: func() []partition.OwnedPartition {
				return []partition.OwnedPartition{{PartitionID: 1, FencingToken: 100}}
			},
		},
		querier,
		&mockOccurrenceWriter{},
		&mockJobWriter{},
		&mockTxBeginner{},
		nil, // no dispatcher
		nil, // no notifier
		nil, // no bpChecker
		tracker,
		testLogger(),
	)

	m.tick(context.Background())

	tenantID := def.TenantID.String()
	depth := tracker.Get(tenantID)
	// With a per-minute cron and 90s-ago lastFire, at least 1 job should be created.
	// The exact count depends on timing relative to minute boundaries.
	if depth < 1 {
		t.Errorf("expected tracker depth >= 1 for tenant %s, got %d", tenantID, depth)
	}
}

// --- Fencing tests ---

func TestMaterializer_StaleFencingTokenSkipsGracefully(t *testing.T) {
	now := time.Now().UTC()
	lastFire := now.Add(-90 * time.Second)
	def, state := makeCronSchedule("* * * * *", &lastFire)

	nft := now.Add(-30 * time.Second)
	state.NextFireTime = &nft

	var jobCreated bool
	var staleTokenNotified bool

	querier := &mockScheduleQuerier{
		queryDueSchedulesFn: func(_ context.Context, _ int, _ time.Time, _ int) ([]*repository.DueSchedule, error) {
			return []*repository.DueSchedule{
				{Definition: def, State: state},
			}, nil
		},
	}

	occWriter := &mockOccurrenceWriter{
		insertInTxFn: func(_ context.Context, _ pgx.Tx, _ *domain.Occurrence, _ int64) (bool, error) {
			// Simulate stale fencing token rejection with current DB token.
			return false, &repository.StaleFencingTokenError{CurrentToken: 99}
		},
	}

	jobWriter := &mockJobWriter{
		insertInTxFn: func(_ context.Context, _ pgx.Tx, _ *domain.Job) (bool, error) {
			jobCreated = true
			return true, nil
		},
	}

	m := NewMaterializer(defaultConfig(),
		&mockPartitionOwner{
			ownedPartitionsFn: func() []partition.OwnedPartition {
				return []partition.OwnedPartition{{PartitionID: 1, FencingToken: 100}}
			},
			onStaleTokenFn: func(partitionID int) {
				staleTokenNotified = true
			},
		},
		querier,
		occWriter,
		jobWriter,
		&mockTxBeginner{},
		nil, // no dispatcher
		nil, // no notifier
		nil, // no bpChecker
		nil, // no depthTracker
		testLogger(),
	)

	m.tick(context.Background())

	// processSchedule should return nil (not error) when stale token detected.
	if jobCreated {
		t.Error("expected NO job to be created when fencing token is stale")
	}
	if !staleTokenNotified {
		t.Error("expected OnStaleToken to be called on partition owner")
	}
}

func TestMaterializer_StaleFencingTokenCurrentTokenExtracted(t *testing.T) {
	// Verify that errors.Is still works with the typed error and errors.As extracts current token.
	staleErr := &repository.StaleFencingTokenError{CurrentToken: 42}

	if !errors.Is(staleErr, partition.ErrStaleFencingToken) {
		t.Error("expected StaleFencingTokenError to unwrap to partition.ErrStaleFencingToken")
	}

	var extracted *repository.StaleFencingTokenError
	if !errors.As(staleErr, &extracted) {
		t.Fatal("expected errors.As to extract StaleFencingTokenError")
	}
	if extracted.CurrentToken != 42 {
		t.Errorf("expected CurrentToken=42, got %d", extracted.CurrentToken)
	}
}

func TestMaterializer_FencingTokenPassedToWriter(t *testing.T) {
	now := time.Now().UTC()
	lastFire := now.Add(-90 * time.Second)
	def, state := makeCronSchedule("* * * * *", &lastFire)

	nft := now.Add(-30 * time.Second)
	state.NextFireTime = &nft

	var capturedInsertToken int64
	var capturedCheckpointToken int64

	querier := &mockScheduleQuerier{
		queryDueSchedulesFn: func(_ context.Context, _ int, _ time.Time, _ int) ([]*repository.DueSchedule, error) {
			return []*repository.DueSchedule{
				{Definition: def, State: state},
			}, nil
		},
	}

	occWriter := &mockOccurrenceWriter{
		insertInTxFn: func(_ context.Context, _ pgx.Tx, _ *domain.Occurrence, fencingToken int64) (bool, error) {
			capturedInsertToken = fencingToken
			return true, nil
		},
		advanceCheckpointInTxFn: func(_ context.Context, _ pgx.Tx, _ string, _ int, _ time.Time, _ *time.Time, _ time.Time, fencingToken int64) error {
			capturedCheckpointToken = fencingToken
			return nil
		},
	}

	m := NewMaterializer(defaultConfig(),
		&mockPartitionOwner{
			ownedPartitionsFn: func() []partition.OwnedPartition {
				return []partition.OwnedPartition{{PartitionID: 1, FencingToken: 42}}
			},
			fencingTokenFn: func(_ int) (int64, bool) {
				return 42, true
			},
		},
		querier,
		occWriter,
		&mockJobWriter{},
		&mockTxBeginner{},
		nil, // no dispatcher
		nil, // no notifier
		nil, // no bpChecker
		nil, // no depthTracker
		testLogger(),
	)

	m.tick(context.Background())

	if capturedInsertToken != 42 {
		t.Errorf("expected InsertInTx to receive fencingToken=42, got %d", capturedInsertToken)
	}
	if capturedCheckpointToken != 42 {
		t.Errorf("expected AdvanceCheckpointInTx to receive fencingToken=42, got %d", capturedCheckpointToken)
	}
}
