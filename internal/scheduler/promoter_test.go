package scheduler

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/oklog/ulid/v2"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/tickengine/tick-engine/internal/observability"
	"github.com/tickengine/tick-engine/internal/repository"
)

// mockPromotionStore implements PromotionStore for testing.
type mockPromotionStore struct {
	queryUpcomingJobsFn func(ctx context.Context, partitionID int, from, to time.Time, limit int) ([]*repository.PromotionEntry, error)
}

func (m *mockPromotionStore) QueryUpcomingJobs(ctx context.Context, partitionID int, from, to time.Time, limit int) ([]*repository.PromotionEntry, error) {
	if m.queryUpcomingJobsFn != nil {
		return m.queryUpcomingJobsFn(ctx, partitionID, from, to, limit)
	}
	return nil, nil
}

func promoterTestLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelWarn}))
}

func makeTestEntries(n int) []*repository.PromotionEntry {
	entries := make([]*repository.PromotionEntry, n)
	now := time.Now().UTC()
	for i := range entries {
		entries[i] = &repository.PromotionEntry{
			JobID:          ulid.Make(),
			TenantID:       ulid.Make(),
			ScheduleID:     ulid.Make(),
			OccurrenceID:   ulid.Make(),
			ScheduledTime:  now.Add(time.Duration(i) * time.Second),
			HandlerRef:     "test-handler",
			Payload:        json.RawMessage(`{}`),
			TimeoutMs:      30000,
			IdempotencyKey: "key-" + ulid.Make().String(),
			PartitionID:    1,
			RetryConfig:    json.RawMessage(`{}`),
			CreatedAt:      now,
		}
	}
	return entries
}

// TestPromoter_Promote_ReturnsEntries verifies that Promote returns
// entries from the store within the lookahead window.
func TestPromoter_Promote_ReturnsEntries(t *testing.T) {
	testEntries := makeTestEntries(3)
	store := &mockPromotionStore{
		queryUpcomingJobsFn: func(_ context.Context, partitionID int, from, to time.Time, limit int) ([]*repository.PromotionEntry, error) {
			if partitionID != 1 {
				t.Errorf("expected partitionID 1, got %d", partitionID)
			}
			if limit != 1000 {
				t.Errorf("expected limit 1000, got %d", limit)
			}
			// Verify time window is approximately correct.
			window := to.Sub(from)
			if window < 110*time.Second || window > 130*time.Second {
				t.Errorf("expected ~2m window, got %v", window)
			}
			return testEntries, nil
		},
	}

	p := NewPromoter(PromoterConfig{
		LookaheadWindow: 2 * time.Minute,
		PollInterval:    10 * time.Second,
	}, 1, store, promoterTestLogger())

	entries, err := p.Promote(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(entries) != 3 {
		t.Errorf("expected 3 entries, got %d", len(entries))
	}
}

// TestPromoter_Promote_Empty verifies that Promote returns nil when store
// returns no entries.
func TestPromoter_Promote_Empty(t *testing.T) {
	store := &mockPromotionStore{
		queryUpcomingJobsFn: func(_ context.Context, _ int, _, _ time.Time, _ int) ([]*repository.PromotionEntry, error) {
			return nil, nil
		},
	}

	p := NewPromoter(PromoterConfig{
		LookaheadWindow: 2 * time.Minute,
		PollInterval:    10 * time.Second,
	}, 1, store, promoterTestLogger())

	entries, err := p.Promote(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(entries) != 0 {
		t.Errorf("expected 0 entries, got %d", len(entries))
	}
}

// TestPromoter_Promote_StoreError verifies that Promote propagates store errors.
func TestPromoter_Promote_StoreError(t *testing.T) {
	store := &mockPromotionStore{
		queryUpcomingJobsFn: func(_ context.Context, _ int, _, _ time.Time, _ int) ([]*repository.PromotionEntry, error) {
			return nil, context.DeadlineExceeded
		},
	}

	p := NewPromoter(PromoterConfig{
		LookaheadWindow: 2 * time.Minute,
		PollInterval:    10 * time.Second,
	}, 1, store, promoterTestLogger())

	_, err := p.Promote(context.Background())
	if err == nil {
		t.Fatal("expected error from store")
	}
}

// TestPromoter_Run_InitialPromote verifies that Run calls promote on startup.
func TestPromoter_Run_InitialPromote(t *testing.T) {
	var callCount int32
	store := &mockPromotionStore{
		queryUpcomingJobsFn: func(_ context.Context, _ int, _, _ time.Time, _ int) ([]*repository.PromotionEntry, error) {
			atomic.AddInt32(&callCount, 1)
			return nil, nil
		},
	}

	p := NewPromoter(PromoterConfig{
		LookaheadWindow: 2 * time.Minute,
		PollInterval:    5 * time.Second, // Long enough not to fire during test
	}, 1, store, promoterTestLogger())

	ctx, cancel := context.WithCancel(context.Background())

	// Run in goroutine, cancel after initial promote has time to execute.
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		p.Run(ctx)
	}()

	// Give initial promote time to execute.
	time.Sleep(100 * time.Millisecond)
	cancel()
	wg.Wait()

	if got := atomic.LoadInt32(&callCount); got < 1 {
		t.Errorf("expected at least 1 promote call on startup, got %d", got)
	}
}

// TestPromoter_Run_RespondsToNotify verifies that Run responds to the
// event-driven notification channel.
func TestPromoter_Run_RespondsToNotify(t *testing.T) {
	var callCount int32
	store := &mockPromotionStore{
		queryUpcomingJobsFn: func(_ context.Context, _ int, _, _ time.Time, _ int) ([]*repository.PromotionEntry, error) {
			atomic.AddInt32(&callCount, 1)
			return nil, nil
		},
	}

	p := NewPromoter(PromoterConfig{
		LookaheadWindow: 2 * time.Minute,
		PollInterval:    1 * time.Hour, // Long enough not to fire during test
	}, 1, store, promoterTestLogger())

	ctx, cancel := context.WithCancel(context.Background())

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		p.Run(ctx)
	}()

	// Wait for initial promote.
	time.Sleep(50 * time.Millisecond)

	// Send notification.
	p.Notify()
	time.Sleep(50 * time.Millisecond)

	cancel()
	wg.Wait()

	// Should have at least 2 calls: initial + notification.
	if got := atomic.LoadInt32(&callCount); got < 2 {
		t.Errorf("expected at least 2 promote calls (initial + notify), got %d", got)
	}
}

// TestPromoter_Run_RespondsToPoll verifies that Run responds to the
// periodic poll ticker.
func TestPromoter_Run_RespondsToPoll(t *testing.T) {
	var callCount int32
	store := &mockPromotionStore{
		queryUpcomingJobsFn: func(_ context.Context, _ int, _, _ time.Time, _ int) ([]*repository.PromotionEntry, error) {
			atomic.AddInt32(&callCount, 1)
			return nil, nil
		},
	}

	p := NewPromoter(PromoterConfig{
		LookaheadWindow: 2 * time.Minute,
		PollInterval:    50 * time.Millisecond, // Short poll interval for test
	}, 1, store, promoterTestLogger())

	ctx, cancel := context.WithCancel(context.Background())

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		p.Run(ctx)
	}()

	// Wait long enough for initial promote + at least one poll.
	time.Sleep(200 * time.Millisecond)
	cancel()
	wg.Wait()

	// Should have at least 2 calls: initial + poll.
	if got := atomic.LoadInt32(&callCount); got < 2 {
		t.Errorf("expected at least 2 promote calls (initial + poll), got %d", got)
	}
}

// TestPromotionLatencyMetric verifies that Promote records PromotionLatency.
func TestPromotionLatencyMetric(t *testing.T) {
	// Create entries with a ScheduledTime in the past so latency is positive.
	testEntries := []*repository.PromotionEntry{
		{
			JobID:          ulid.Make(),
			TenantID:       ulid.Make(),
			ScheduleID:     ulid.Make(),
			OccurrenceID:   ulid.Make(),
			ScheduledTime:  time.Now().UTC().Add(-5 * time.Second),
			HandlerRef:     "test-handler",
			Payload:        json.RawMessage(`{}`),
			TimeoutMs:      30000,
			IdempotencyKey: "key-lat",
			PartitionID:    99,
			RetryConfig:    json.RawMessage(`{}`),
			CreatedAt:      time.Now().UTC(),
		},
	}
	store := &mockPromotionStore{
		queryUpcomingJobsFn: func(_ context.Context, _ int, _, _ time.Time, _ int) ([]*repository.PromotionEntry, error) {
			return testEntries, nil
		},
	}

	p := NewPromoter(PromoterConfig{
		LookaheadWindow: 2 * time.Minute,
		PollInterval:    10 * time.Second,
	}, 99, store, promoterTestLogger())

	beforeCount := histogramSampleCount(t, observability.PromotionLatency, "99")

	_, err := p.Promote(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	afterCount := histogramSampleCount(t, observability.PromotionLatency, "99")
	if delta := afterCount - beforeCount; delta != 1 {
		t.Errorf("PromotionLatency sample count delta = %d, want 1", delta)
	}
}

// histogramSampleCount collects from a HistogramVec and returns the sample_count
// for the given partition_id label value.
func histogramSampleCount(t *testing.T, hv *prometheus.HistogramVec, partitionID string) uint64 {
	t.Helper()
	ch := make(chan prometheus.Metric, 100)
	hv.Collect(ch)
	close(ch)

	for m := range ch {
		d := &dto.Metric{}
		if err := m.Write(d); err != nil {
			continue
		}
		if d.Histogram == nil {
			continue
		}
		for _, lp := range d.Label {
			if lp.GetName() == "partition_id" && lp.GetValue() == partitionID {
				return d.Histogram.GetSampleCount()
			}
		}
	}
	return 0
}

// TestPromoter_Notify_NonBlocking verifies that Notify does not block
// when the channel is full.
func TestPromoter_Notify_NonBlocking(t *testing.T) {
	p := NewPromoter(PromoterConfig{
		LookaheadWindow: 2 * time.Minute,
		PollInterval:    10 * time.Second,
	}, 1, &mockPromotionStore{}, promoterTestLogger())

	// Fill the notify channel.
	p.Notify()

	// Second call should not block.
	done := make(chan struct{})
	go func() {
		p.Notify()
		close(done)
	}()

	select {
	case <-done:
		// Success: did not block.
	case <-time.After(1 * time.Second):
		t.Fatal("Notify() blocked when channel was full")
	}
}
