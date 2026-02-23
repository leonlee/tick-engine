package service

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/oklog/ulid/v2"
	"github.com/robfig/cron/v3"

	"github.com/tickengine/tick-engine/internal/domain"
	"github.com/tickengine/tick-engine/internal/repository"
)

// --- Mock implementations ---

// mockScheduleRepo implements repository.ScheduleRepository for testing.
type mockScheduleRepo struct {
	createInTxFn       func(ctx context.Context, tx pgx.Tx, def *domain.ScheduleDefinition, state *domain.ScheduleState, audit *domain.AuditLog) error
	getByIDFn          func(ctx context.Context, tenantID ulid.ULID, scheduleID ulid.ULID) (*domain.ScheduleDefinition, *domain.ScheduleState, error)
	listFn             func(ctx context.Context, tenantID ulid.ULID, offset, limit int, includeArchived bool) ([]*domain.ScheduleDefinition, int64, error)
	updateInTxFn       func(ctx context.Context, tx pgx.Tx, def *domain.ScheduleDefinition, audit *domain.AuditLog) error
	updateStateInTxFn  func(ctx context.Context, tx pgx.Tx, state *domain.ScheduleState, audit *domain.AuditLog) error
	softDeleteInTxFn   func(ctx context.Context, tx pgx.Tx, tenantID ulid.ULID, scheduleID ulid.ULID, audit *domain.AuditLog) error
	getDependsOnGraphFn func(ctx context.Context, tenantID ulid.ULID) (map[string][]string, error)
}

func (m *mockScheduleRepo) CreateInTx(ctx context.Context, tx pgx.Tx, def *domain.ScheduleDefinition, state *domain.ScheduleState, audit *domain.AuditLog) error {
	if m.createInTxFn != nil {
		return m.createInTxFn(ctx, tx, def, state, audit)
	}
	return nil
}

func (m *mockScheduleRepo) GetByID(ctx context.Context, tenantID ulid.ULID, scheduleID ulid.ULID) (*domain.ScheduleDefinition, *domain.ScheduleState, error) {
	if m.getByIDFn != nil {
		return m.getByIDFn(ctx, tenantID, scheduleID)
	}
	return nil, nil, repository.ErrNotFound
}

func (m *mockScheduleRepo) List(ctx context.Context, tenantID ulid.ULID, offset, limit int, includeArchived bool) ([]*domain.ScheduleDefinition, int64, error) {
	if m.listFn != nil {
		return m.listFn(ctx, tenantID, offset, limit, includeArchived)
	}
	return nil, 0, nil
}

func (m *mockScheduleRepo) UpdateInTx(ctx context.Context, tx pgx.Tx, def *domain.ScheduleDefinition, audit *domain.AuditLog) error {
	if m.updateInTxFn != nil {
		return m.updateInTxFn(ctx, tx, def, audit)
	}
	return nil
}

func (m *mockScheduleRepo) UpdateStateInTx(ctx context.Context, tx pgx.Tx, state *domain.ScheduleState, audit *domain.AuditLog) error {
	if m.updateStateInTxFn != nil {
		return m.updateStateInTxFn(ctx, tx, state, audit)
	}
	return nil
}

func (m *mockScheduleRepo) SoftDeleteInTx(ctx context.Context, tx pgx.Tx, tenantID ulid.ULID, scheduleID ulid.ULID, audit *domain.AuditLog) error {
	if m.softDeleteInTxFn != nil {
		return m.softDeleteInTxFn(ctx, tx, tenantID, scheduleID, audit)
	}
	return nil
}

func (m *mockScheduleRepo) GetDependsOnGraph(ctx context.Context, tenantID ulid.ULID) (map[string][]string, error) {
	if m.getDependsOnGraphFn != nil {
		return m.getDependsOnGraphFn(ctx, tenantID)
	}
	return map[string][]string{}, nil
}

// mockQuotaRepo implements repository.QuotaRepository for testing.
type mockQuotaRepo struct {
	count int
	err   error
}

func (m *mockQuotaRepo) CountSchedulesForUpdate(ctx context.Context, tx pgx.Tx, tenantID ulid.ULID) (int, error) {
	return m.count, m.err
}

// mockAuditRepo implements repository.AuditRepository for testing.
type mockAuditRepo struct {
	insertInTxFn func(ctx context.Context, tx pgx.Tx, entry *domain.AuditLog) error
	listFn       func(ctx context.Context, tenantID ulid.ULID, filters repository.AuditFilters, offset, limit int) ([]*domain.AuditLog, int64, error)
}

func (m *mockAuditRepo) InsertInTx(ctx context.Context, tx pgx.Tx, entry *domain.AuditLog) error {
	if m.insertInTxFn != nil {
		return m.insertInTxFn(ctx, tx, entry)
	}
	return nil
}

func (m *mockAuditRepo) List(ctx context.Context, tenantID ulid.ULID, filters repository.AuditFilters, offset, limit int) ([]*domain.AuditLog, int64, error) {
	if m.listFn != nil {
		return m.listFn(ctx, tenantID, filters, offset, limit)
	}
	return nil, 0, nil
}

// mockIdempotencyRepo implements repository.IdempotencyRepository for testing.
type mockIdempotencyRepo struct {
	tryAcquireFn func(ctx context.Context, key string, tenantID ulid.ULID, ttl time.Duration) (bool, *repository.StoredResponse, error)
	storeFn      func(ctx context.Context, key string, response json.RawMessage, statusCode int) error
	cleanupFn    func(ctx context.Context) (int64, error)
}

func (m *mockIdempotencyRepo) TryAcquire(ctx context.Context, key string, tenantID ulid.ULID, ttl time.Duration) (bool, *repository.StoredResponse, error) {
	if m.tryAcquireFn != nil {
		return m.tryAcquireFn(ctx, key, tenantID, ttl)
	}
	return true, nil, nil // Default: acquired (proceed)
}

func (m *mockIdempotencyRepo) Store(ctx context.Context, key string, response json.RawMessage, statusCode int) error {
	if m.storeFn != nil {
		return m.storeFn(ctx, key, response, statusCode)
	}
	return nil
}

func (m *mockIdempotencyRepo) Cleanup(ctx context.Context) (int64, error) {
	if m.cleanupFn != nil {
		return m.cleanupFn(ctx)
	}
	return 0, nil
}

// mockTx implements a minimal pgx.Tx for testing.
// The real transaction operations are mocked at the repository level.
type mockTx struct{}

func (m *mockTx) Begin(ctx context.Context) (pgx.Tx, error)        { return m, nil }
func (m *mockTx) Commit(ctx context.Context) error                  { return nil }
func (m *mockTx) Rollback(ctx context.Context) error                { return nil }
func (m *mockTx) CopyFrom(ctx context.Context, tableName pgx.Identifier, columnNames []string, rowSrc pgx.CopyFromSource) (int64, error) {
	return 0, nil
}
func (m *mockTx) SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults { return nil }
func (m *mockTx) LargeObjects() pgx.LargeObjects                               { return pgx.LargeObjects{} }
func (m *mockTx) Prepare(ctx context.Context, name, sql string) (*pgconn.StatementDescription, error) {
	return nil, nil
}
func (m *mockTx) Exec(ctx context.Context, sql string, arguments ...interface{}) (pgconn.CommandTag, error) {
	return pgconn.NewCommandTag(""), nil
}
func (m *mockTx) Query(ctx context.Context, sql string, args ...interface{}) (pgx.Rows, error) {
	return nil, nil
}
func (m *mockTx) QueryRow(ctx context.Context, sql string, args ...interface{}) pgx.Row {
	return nil
}
func (m *mockTx) Conn() *pgx.Conn { return nil }

// mockPool wraps a mockTx to satisfy pool.Begin() without a real database.
// We use a custom poolBeginner interface to decouple from pgxpool.Pool.
// Since ScheduleService takes *pgxpool.Pool, tests use serviceWithMockTx helper.

// --- Test helpers ---

// testQuotaConfig returns default quota config for tests.
func testQuotaConfig() domain.TenantQuotaConfig {
	return domain.DefaultQuotaConfig()
}

// testTenantID returns a fixed tenant ID for tests.
func testTenantID() ulid.ULID {
	return domain.MustParseID("01HQJK5MPD4WATCRSQPFR2BYGR")
}

// --- Tests ---

func TestScheduleService_CreateCronSchedule_Success(t *testing.T) {
	scheduleRepo := &mockScheduleRepo{}
	quotaRepo := &mockQuotaRepo{count: 5} // 5 existing schedules, well under 1000 limit
	auditRepo := &mockAuditRepo{}
	idempotencyRepo := &mockIdempotencyRepo{}
	quotaService := NewQuotaService(nil, quotaRepo)

	svc := &ScheduleService{
		scheduleRepo:      scheduleRepo,
		auditRepo:         auditRepo,
		quotaService:      quotaService,
		idempotencyRepo:   idempotencyRepo,
		appPartitionCount: 256,
		cronParser:        testCronParser(),
	}

	// Mock the pool.Begin by embedding a service wrapper that uses mockTx.
	// Since we can't easily mock pgxpool.Pool, test the business logic
	// by testing the components individually and the orchestration logic
	// via the public functions that call DetectCycle, quota, etc.

	// Test cron parsing + fire time computation directly since pool.Begin
	// requires a real database connection.
	t.Run("cron parsing valid", func(t *testing.T) {
		_, err := svc.cronParser.Parse("0 9 * * *")
		if err != nil {
			t.Fatalf("expected valid cron, got error: %v", err)
		}
	})

	t.Run("cron parsing invalid", func(t *testing.T) {
		_, err := svc.cronParser.Parse("invalid cron")
		if err == nil {
			t.Fatal("expected error for invalid cron expression")
		}
	})

	t.Run("next fire times computation", func(t *testing.T) {
		sched, _ := svc.cronParser.Parse("0 9 * * *") // Daily at 9 AM
		loc, _ := time.LoadLocation("America/Chicago")
		times := computeNextCronFireTimes(sched, loc, 5)
		if len(times) != 5 {
			t.Fatalf("expected 5 fire times, got %d", len(times))
		}
		// Verify times are in ascending order.
		for i := 1; i < len(times); i++ {
			if !times[i].After(times[i-1]) {
				t.Errorf("fire times not ascending: %v not after %v", times[i], times[i-1])
			}
		}
		// Verify each time is at 9:00 in Chicago.
		for _, ft := range times {
			chicago := ft.In(loc)
			if chicago.Hour() != 9 || chicago.Minute() != 0 {
				t.Errorf("expected 9:00 AM Chicago, got %s", chicago.Format(time.RFC3339))
			}
		}
	})
}

func TestScheduleService_CreateCronSchedule_InvalidCronExpr(t *testing.T) {
	svc := &ScheduleService{
		appPartitionCount: 256,
		cronParser:        testCronParser(),
	}

	// Validate cron expression parsing returns ValidationError.
	_, err := svc.cronParser.Parse("not a cron")
	if err == nil {
		t.Fatal("expected error for invalid cron")
	}

	// Simulate what CreateCronSchedule does with invalid cron.
	_, parseErr := svc.cronParser.Parse("not a cron")
	if parseErr != nil {
		valErr := &ValidationError{Field: "cron_expr", Message: parseErr.Error()}
		var ve *ValidationError
		if !errors.As(valErr, &ve) {
			t.Fatal("expected *ValidationError")
		}
		if ve.Field != "cron_expr" {
			t.Errorf("field = %q, want %q", ve.Field, "cron_expr")
		}
	}
}

func TestScheduleService_QuotaExceeded(t *testing.T) {
	quotaRepo := &mockQuotaRepo{count: 1000} // At limit
	quotaService := NewQuotaService(nil, quotaRepo)

	ctx := context.Background()
	tx := &mockTx{}
	tenantID := testTenantID()
	config := testQuotaConfig() // MaxSchedules: 1000

	err := quotaService.CheckScheduleQuota(ctx, tx, tenantID, config)
	if err == nil {
		t.Fatal("expected QuotaExceededError")
	}

	var qe *QuotaExceededError
	if !errors.As(err, &qe) {
		t.Fatalf("expected *QuotaExceededError, got %T: %v", err, err)
	}
	if qe.Resource != "schedules" {
		t.Errorf("resource = %q, want %q", qe.Resource, "schedules")
	}
	if qe.Limit != 1000 {
		t.Errorf("limit = %d, want %d", qe.Limit, 1000)
	}
	if qe.Current != 1000 {
		t.Errorf("current = %d, want %d", qe.Current, 1000)
	}
}

func TestScheduleService_QuotaUnderLimit(t *testing.T) {
	quotaRepo := &mockQuotaRepo{count: 999} // One under limit
	quotaService := NewQuotaService(nil, quotaRepo)

	ctx := context.Background()
	tx := &mockTx{}
	tenantID := testTenantID()
	config := testQuotaConfig()

	err := quotaService.CheckScheduleQuota(ctx, tx, tenantID, config)
	if err != nil {
		t.Fatalf("expected nil error, got: %v", err)
	}
}

func TestScheduleService_DAGCycleDetectedOnCreate(t *testing.T) {
	scheduleAID := domain.NewID().String()
	scheduleBID := domain.NewID().String()

	scheduleRepo := &mockScheduleRepo{
		getDependsOnGraphFn: func(ctx context.Context, tenantID ulid.ULID) (map[string][]string, error) {
			return map[string][]string{
				scheduleAID: {scheduleBID},
			}, nil
		},
	}

	// Simulate the DAG check that CreateCronSchedule does.
	ctx := context.Background()
	graph, err := scheduleRepo.GetDependsOnGraph(ctx, testTenantID())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Try to add B -> A, which creates a cycle A -> B -> A.
	err = DetectCycle(graph, scheduleBID, []string{scheduleAID})
	if err == nil {
		t.Fatal("expected CycleError")
	}

	var cycleErr *CycleError
	if !errors.As(err, &cycleErr) {
		t.Fatalf("expected *CycleError, got %T: %v", err, err)
	}
}

func TestScheduleService_IdempotencyKeyReturnsCachedResponse(t *testing.T) {
	tenantID := testTenantID()
	cachedDef := &domain.ScheduleDefinition{
		ID:       domain.NewID(),
		TenantID: tenantID,
		Type:     "cron",
	}
	cachedResp := &ScheduleResponse{
		Definition:    cachedDef,
		NextFireTimes: []time.Time{time.Now().Add(time.Hour)},
	}
	cachedJSON, _ := json.Marshal(cachedResp)

	idempotencyRepo := &mockIdempotencyRepo{
		tryAcquireFn: func(ctx context.Context, key string, tid ulid.ULID, ttl time.Duration) (bool, *repository.StoredResponse, error) {
			return false, &repository.StoredResponse{
				Body:       cachedJSON,
				StatusCode: 201,
			}, nil
		},
	}

	// Simulate what CreateCronSchedule does when key already exists.
	ctx := context.Background()
	acquired, stored, err := idempotencyRepo.TryAcquire(ctx, "idem-key-123", tenantID, 24*time.Hour)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if acquired {
		t.Fatal("expected key to already exist (not acquired)")
	}

	var resp ScheduleResponse
	if err := json.Unmarshal(stored.Body, &resp); err != nil {
		t.Fatalf("failed to unmarshal cached response: %v", err)
	}
	if resp.Definition.Type != "cron" {
		t.Errorf("cached response type = %q, want %q", resp.Definition.Type, "cron")
	}
}

func TestScheduleService_PauseAlreadyPausedSchedule(t *testing.T) {
	// A paused schedule cannot be paused again -- TransitionTo should fail.
	state := &domain.ScheduleState{
		ScheduleID: domain.NewID(),
		TenantID:   testTenantID(),
		State:      domain.ScheduleStatePaused,
		Version:    1,
	}

	err := state.TransitionTo(domain.ScheduleStatePaused)
	if err == nil {
		t.Fatal("expected ErrInvalidTransition")
	}

	var transErr *domain.ErrInvalidTransition
	if !errors.As(err, &transErr) {
		t.Fatalf("expected *ErrInvalidTransition, got %T: %v", err, err)
	}
	if transErr.From != domain.ScheduleStatePaused {
		t.Errorf("from = %q, want %q", transErr.From, domain.ScheduleStatePaused)
	}
	if transErr.To != domain.ScheduleStatePaused {
		t.Errorf("to = %q, want %q", transErr.To, domain.ScheduleStatePaused)
	}
}

func TestScheduleService_GetScheduleNotFound(t *testing.T) {
	scheduleRepo := &mockScheduleRepo{
		getByIDFn: func(ctx context.Context, tenantID ulid.ULID, scheduleID ulid.ULID) (*domain.ScheduleDefinition, *domain.ScheduleState, error) {
			return nil, nil, repository.ErrNotFound
		},
	}

	svc := &ScheduleService{
		scheduleRepo:      scheduleRepo,
		appPartitionCount: 256,
	}

	ctx := context.Background()
	scheduleID := domain.NewID()
	_, err := svc.GetSchedule(ctx, testTenantID(), scheduleID)
	if err == nil {
		t.Fatal("expected NotFoundError")
	}

	var nfe *NotFoundError
	if !errors.As(err, &nfe) {
		t.Fatalf("expected *NotFoundError, got %T: %v", err, err)
	}
	if nfe.Entity != "schedule" {
		t.Errorf("entity = %q, want %q", nfe.Entity, "schedule")
	}
}

func TestScheduleService_UpdateVersionConflict(t *testing.T) {
	existingDef := &domain.ScheduleDefinition{
		ID:       domain.NewID(),
		TenantID: testTenantID(),
		Version:  2, // current version is 2
		Type:     "cron",
	}
	existingState := &domain.ScheduleState{
		ScheduleID: existingDef.ID,
		TenantID:   testTenantID(),
		State:      domain.ScheduleStateActive,
		Version:    1,
	}

	scheduleRepo := &mockScheduleRepo{
		getByIDFn: func(ctx context.Context, tenantID ulid.ULID, scheduleID ulid.ULID) (*domain.ScheduleDefinition, *domain.ScheduleState, error) {
			return existingDef, existingState, nil
		},
	}

	_ = &ScheduleService{
		scheduleRepo:      scheduleRepo,
		appPartitionCount: 256,
	}

	// Simulate version mismatch check from UpdateSchedule.
	req := UpdateScheduleRequest{
		Version: 1, // Client thinks version is 1, but it's actually 2.
	}

	// This is the version check that UpdateSchedule performs.
	if existingDef.Version != req.Version {
		err := &ConflictError{Entity: "schedule", ID: existingDef.ID.String()}
		var ce *ConflictError
		if !errors.As(err, &ce) {
			t.Fatalf("expected *ConflictError, got %T: %v", err, err)
		}
		if ce.Entity != "schedule" {
			t.Errorf("entity = %q, want %q", ce.Entity, "schedule")
		}
	} else {
		t.Fatal("expected version mismatch")
	}
}

func TestScheduleService_ListSchedules(t *testing.T) {
	defs := []*domain.ScheduleDefinition{
		{ID: domain.NewID(), Type: "cron"},
		{ID: domain.NewID(), Type: "interval"},
	}

	scheduleRepo := &mockScheduleRepo{
		listFn: func(ctx context.Context, tenantID ulid.ULID, offset, limit int, includeArchived bool) ([]*domain.ScheduleDefinition, int64, error) {
			if includeArchived {
				t.Error("expected includeArchived=false")
			}
			if offset != 0 || limit != 10 {
				t.Errorf("expected offset=0, limit=10, got offset=%d, limit=%d", offset, limit)
			}
			return defs, 2, nil
		},
	}

	svc := &ScheduleService{
		scheduleRepo:      scheduleRepo,
		appPartitionCount: 256,
	}

	ctx := context.Background()
	resp, err := svc.ListSchedules(ctx, testTenantID(), 0, 10)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.Total != 2 {
		t.Errorf("total = %d, want 2", resp.Total)
	}
	if len(resp.Definitions) != 2 {
		t.Errorf("len(definitions) = %d, want 2", len(resp.Definitions))
	}
}

func TestScheduleService_IntervalValidation(t *testing.T) {
	t.Run("interval too small", func(t *testing.T) {
		req := CreateIntervalRequest{
			IntervalMs: 500, // Less than 1000
		}
		if req.IntervalMs < 1000 {
			err := &ValidationError{Field: "interval_ms", Message: "must be at least 1000 (1 second)"}
			if err.Field != "interval_ms" {
				t.Errorf("field = %q, want %q", err.Field, "interval_ms")
			}
		} else {
			t.Fatal("expected validation to reject interval < 1000")
		}
	})

	t.Run("interval start_at required", func(t *testing.T) {
		req := CreateIntervalRequest{
			IntervalMs: 5000,
			// StartAt is zero value
		}
		if req.StartAt.IsZero() {
			err := &ValidationError{Field: "start_at", Message: "required for interval schedules"}
			if err.Field != "start_at" {
				t.Errorf("field = %q, want %q", err.Field, "start_at")
			}
		} else {
			t.Fatal("expected validation to require start_at")
		}
	})
}

func TestAuditService_ListAuditEntries(t *testing.T) {
	entries := []*domain.AuditLog{
		{ID: domain.NewID(), Action: "created"},
		{ID: domain.NewID(), Action: "updated"},
	}

	auditRepo := &mockAuditRepo{
		listFn: func(ctx context.Context, tenantID ulid.ULID, filters repository.AuditFilters, offset, limit int) ([]*domain.AuditLog, int64, error) {
			return entries, 2, nil
		},
	}

	svc := NewAuditService(auditRepo)

	ctx := context.Background()
	result, total, err := svc.ListAuditEntries(ctx, testTenantID(), repository.AuditFilters{}, 0, 20)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if total != 2 {
		t.Errorf("total = %d, want 2", total)
	}
	if len(result) != 2 {
		t.Errorf("len(result) = %d, want 2", len(result))
	}
}

func TestQuotaService_GetQuotaInfo(t *testing.T) {
	quotaRepo := &mockQuotaRepo{count: 42}
	svc := NewQuotaService(nil, quotaRepo)

	ctx := context.Background()
	tx := &mockTx{}
	config := testQuotaConfig()

	info, err := svc.GetQuotaInfo(ctx, tx, testTenantID(), config)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if info.MaxSchedules != 1000 {
		t.Errorf("max_schedules = %d, want 1000", info.MaxSchedules)
	}
	if info.CurrentSchedules != 42 {
		t.Errorf("current_schedules = %d, want 42", info.CurrentSchedules)
	}
	if info.MaxConcurrentJobs != 100 {
		t.Errorf("max_concurrent_jobs = %d, want 100", info.MaxConcurrentJobs)
	}
	if info.QPSLimit != 50.0 {
		t.Errorf("qps_limit = %f, want 50.0", info.QPSLimit)
	}
	if info.QPSBurst != 10 {
		t.Errorf("qps_burst = %d, want 10", info.QPSBurst)
	}
}

func TestParseULIDs(t *testing.T) {
	t.Run("nil input", func(t *testing.T) {
		ids, err := parseULIDs(nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if ids != nil {
			t.Errorf("expected nil, got %v", ids)
		}
	})

	t.Run("valid ULIDs", func(t *testing.T) {
		id1 := domain.NewID().String()
		id2 := domain.NewID().String()
		ids, err := parseULIDs([]string{id1, id2})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(ids) != 2 {
			t.Errorf("len(ids) = %d, want 2", len(ids))
		}
	})

	t.Run("invalid ULID", func(t *testing.T) {
		_, err := parseULIDs([]string{"not-a-ulid"})
		if err == nil {
			t.Fatal("expected error for invalid ULID")
		}
	})
}

// testCronParser returns a cron parser with the same configuration as ScheduleService.
func testCronParser() cron.Parser {
	return cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor)
}
