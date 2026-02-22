package repository

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/oklog/ulid/v2"
)

// StoredResponse represents a previously stored idempotency response.
type StoredResponse struct {
	Body       json.RawMessage
	StatusCode int
}

// IdempotencyRepository defines the data access interface for idempotency key management.
type IdempotencyRepository interface {
	// TryAcquire attempts to claim an idempotency key.
	// Returns (true, nil, nil) if acquired (caller should proceed).
	// Returns (false, storedResponse, nil) if key already exists (caller should return stored response).
	TryAcquire(ctx context.Context, key string, tenantID ulid.ULID, ttl time.Duration) (acquired bool, stored *StoredResponse, err error)

	// Store saves the response for an acquired idempotency key.
	Store(ctx context.Context, key string, response json.RawMessage, statusCode int) error

	// Cleanup deletes expired idempotency keys.
	Cleanup(ctx context.Context) (int64, error)
}

// pgxIdempotencyRepository implements IdempotencyRepository using pgx.
type pgxIdempotencyRepository struct {
	pool *pgxpool.Pool
}

// NewIdempotencyRepository creates a new pgx-based idempotency repository.
func NewIdempotencyRepository(pool *pgxpool.Pool) IdempotencyRepository {
	return &pgxIdempotencyRepository{pool: pool}
}

// TryAcquire attempts to claim an idempotency key using INSERT ON CONFLICT with the xmax trick.
// The xmax = 0 check detects whether the row was actually inserted (new) or returned from
// the conflict path (existing). This prevents race conditions on concurrent requests with the
// same idempotency key.
func (r *pgxIdempotencyRepository) TryAcquire(ctx context.Context, key string, tenantID ulid.ULID, ttl time.Duration) (bool, *StoredResponse, error) {
	var (
		body       json.RawMessage
		statusCode int
		inserted   bool
	)

	expiresAt := time.Now().Add(ttl)

	err := r.pool.QueryRow(ctx, `
		INSERT INTO idempotency_keys (key, tenant_id, response, status_code, created_at, expires_at)
		VALUES ($1, $2, '{}'::jsonb, 0, NOW(), $3)
		ON CONFLICT (key) DO UPDATE SET key = idempotency_keys.key
		RETURNING response, status_code, (xmax = 0) AS inserted`,
		key, tenantID.String(), expiresAt,
	).Scan(&body, &statusCode, &inserted)
	if err != nil {
		return false, nil, fmt.Errorf("try acquire idempotency key: %w", err)
	}

	if !inserted {
		// Key already existed -- return stored response.
		return false, &StoredResponse{
			Body:       body,
			StatusCode: statusCode,
		}, nil
	}

	// Key is new -- caller should proceed with the operation, then call Store().
	return true, nil, nil
}

// Store saves the response for an acquired idempotency key.
func (r *pgxIdempotencyRepository) Store(ctx context.Context, key string, response json.RawMessage, statusCode int) error {
	_, err := r.pool.Exec(ctx, `
		UPDATE idempotency_keys SET response = $1, status_code = $2
		WHERE key = $3`,
		response, statusCode, key,
	)
	if err != nil {
		return fmt.Errorf("store idempotency response: %w", err)
	}
	return nil
}

// Cleanup deletes expired idempotency keys and returns the number of rows removed.
func (r *pgxIdempotencyRepository) Cleanup(ctx context.Context) (int64, error) {
	tag, err := r.pool.Exec(ctx, `
		DELETE FROM idempotency_keys
		WHERE expires_at < NOW()`)
	if err != nil {
		return 0, fmt.Errorf("cleanup expired idempotency keys: %w", err)
	}
	return tag.RowsAffected(), nil
}

// Ensure pgxIdempotencyRepository implements IdempotencyRepository at compile time.
var _ IdempotencyRepository = (*pgxIdempotencyRepository)(nil)
