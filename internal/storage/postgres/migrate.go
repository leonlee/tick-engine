package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"log"

	"github.com/pressly/goose/v3"

	// Register pgx as database/sql driver for goose compatibility.
	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/tickengine/tick-engine/internal/storage/migrations"
)

// RunMigrations applies all pending database migrations using the goose
// Provider API. It opens a separate *sql.DB connection (not a pgxpool.Pool)
// because goose requires the database/sql interface.
func RunMigrations(ctx context.Context, dsn string) error {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return fmt.Errorf("open migration db connection: %w", err)
	}
	defer db.Close()

	provider, err := goose.NewProvider(
		goose.DialectPostgres,
		db,
		migrations.FS,
	)
	if err != nil {
		return fmt.Errorf("create migration provider: %w", err)
	}

	results, err := provider.Up(ctx)
	if err != nil {
		return fmt.Errorf("run migrations up: %w", err)
	}

	for _, r := range results {
		log.Printf("applied migration %d (%s) in %s", r.Source.Version, r.Source.Path, r.Duration)
	}

	return nil
}

// RollbackMigrations rolls back the most recent migration using the goose
// Provider API. Useful for testing and development.
func RollbackMigrations(ctx context.Context, dsn string) error {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return fmt.Errorf("open migration db connection: %w", err)
	}
	defer db.Close()

	provider, err := goose.NewProvider(
		goose.DialectPostgres,
		db,
		migrations.FS,
	)
	if err != nil {
		return fmt.Errorf("create migration provider: %w", err)
	}

	result, err := provider.Down(ctx)
	if err != nil {
		return fmt.Errorf("run migration down: %w", err)
	}

	if result != nil {
		log.Printf("rolled back migration %d (%s) in %s", result.Source.Version, result.Source.Path, result.Duration)
	}

	return nil
}
