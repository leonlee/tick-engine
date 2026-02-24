# Phase 1: Schema and Domain Foundation - Research

**Researched:** 2026-02-21
**Domain:** PostgreSQL schema design, Go domain modeling, database migrations, connection pooling, application configuration
**Confidence:** HIGH

## Summary

Phase 1 establishes the database schema and Go domain layer as the single source of truth for all subsequent phases. The technology choices are well-established in the Go ecosystem: pgx v5 for PostgreSQL connectivity with pgxpool for connection pooling, goose v3 for migrations with embedded SQL files, oklog/ulid v2 for ULID-based ID generation, and koanf v2 for TOML + environment variable configuration.

The schema design draws directly from the `concepts.md` specification but must be reconciled with the richer state machine definitions agreed upon in CONTEXT.md (e.g., more granular occurrence states, lease FSM, tenant lifecycle states). PostgreSQL hash partitioning will be used for high-volume tables (jobs, runs) with a fixed partition count set at deploy time. The Go domain layer implements strict FSMs with explicit transition tables using simple `map[State][]State` constants -- no external FSM library needed.

**Primary recommendation:** Use the standard Go infrastructure stack (pgx + goose + ulid + koanf) with no custom solutions. Focus effort on getting the schema right -- column types, constraints, partial indexes, and partition DDL -- since every subsequent phase depends on this foundation.

<user_constraints>
## User Constraints (from CONTEXT.md)

### Locked Decisions
- Strict FSM with explicit transition tables per entity type -- invalid transitions return errors
- Rich branching states for jobs/runs (queued, running, paused, cancelled, timed_out, succeeded, failed, dead_lettered as distinct states)
- Granular occurrence states: pending, fired, skipped_misfire, caught_up, clamped -- each misfire outcome is a distinct state
- Lease as first-class entity with its own FSM (acquired, active, released, expired, fenced)
- Tenant lifecycle states: active, suspended, deactivated -- suspended tenants' schedules don't fire
- Transitions enforced in Go domain layer only (not at DB level) -- DB stores whatever Go writes
- State transition history captured via audit_log table only, not on entities themselves
- Per-entity version field for optimistic concurrency control (UPDATE ... WHERE version = X)
- Soft delete for schedules -- deleted state is reversible, schedules can be restored
- Dead letter is terminal -- replay creates a new job with a reference back to the dead letter entry
- Transition tables defined as simple map constants: map[State][]State per entity type
- Shared ErrInvalidTransition error type with fields for entity type, from-state, to-state
- JSONB for user-defined payloads, config blobs, and metadata; normalized tables for core relational data
- Soft-deleted records excluded by default in repository layer (WHERE deleted_at IS NULL); callers opt-in to see deleted
- Incremental index strategy: Phase 1 includes structural indexes (PKs, FKs, unique constraints); later phases add performance indexes
- PostgreSQL native table partitioning on high-volume tables (jobs, runs)
- Audit log is truly immutable -- append-only, no updates, no deletes; compliance via retention policies
- Fixed partition count set at deploy time (change requires migration)
- Hash of schedule ID determines partition assignment -- uniform distribution across partitions
- Partition assignment computed at query time from hash(schedule_id) % partition_count -- no partition_id column stored on rows
- TOML config file for defaults, environment variables override any value
- Env var prefix: TICK_ (e.g., TICK_DB_URL, TICK_LEASE_TTL, TICK_LOG_LEVEL)
- Fail fast at startup -- validate all required config on boot, crash immediately with clear error on invalid config

### Claude's Discretion
- Timestamp handling strategy (timestamptz vs timestamp + tz column) based on DST/timezone requirements
- Table/column naming conventions based on schema size
- Migration file structure (single vs logical groups)
- Default partition count based on typical distributed scheduler deployments

### Deferred Ideas (OUT OF SCOPE)
None -- discussion stayed within phase scope
</user_constraints>

## Standard Stack

### Core
| Library | Version | Purpose | Why Standard |
|---------|---------|---------|--------------|
| [jackc/pgx](https://github.com/jackc/pgx) | v5.8.x | PostgreSQL driver and toolkit | De facto Go PostgreSQL driver; native protocol, no CGo, pgxpool for connection pooling, JSONB support, type-safe queries |
| [pressly/goose](https://github.com/pressly/goose) | v3.26.0 | Database migrations | Provider API (v3.16+) eliminates global state; supports embedded SQL via embed.FS; forward/backward migrations; PostgreSQL session locking |
| [oklog/ulid](https://github.com/oklog/ulid) | v2.1.1 | ULID-based ID generation | Lexicographically sortable, time-ordered, 128-bit; ulid.Make() is thread-safe via DefaultEntropy; monotonic within millisecond |
| [knadh/koanf](https://github.com/knadh/koanf) | v2.3.2 | Configuration management | Lighter than viper, fewer dependencies; TOML parser + env provider with prefix support; struct unmarshaling via tags |

### Supporting
| Library | Version | Purpose | When to Use |
|---------|---------|---------|-------------|
| jackc/pgx/v5/pgxpool | (included in pgx) | Connection pooling | Always -- wraps pgx connections in a concurrency-safe pool with health checks |
| jackc/pgx/v5/stdlib | (included in pgx) | database/sql compatibility | When goose needs a *sql.DB (goose Provider requires *sql.DB, not pgxpool) |
| knadh/koanf/parsers/toml | (koanf module) | TOML file parsing | Loading the TOML config file |
| knadh/koanf/providers/file | (koanf module) | File-based config source | Reading config.toml from disk |
| knadh/koanf/providers/env | (koanf module) | Environment variable source | TICK_ prefixed env var overrides |

### Alternatives Considered
| Instead of | Could Use | Tradeoff |
|------------|-----------|----------|
| koanf | spf13/viper | Viper has more features but heavier dependency tree, global state issues; koanf is cleaner for this use case |
| oklog/ulid | google/uuid (v7) | UUID v7 is also time-ordered but ULID has better string representation (26 chars, Crockford base32); ULID is the explicit project choice |
| goose | golang-migrate/migrate | migrate is popular but goose's Provider API and embedded FS support are superior for programmatic use |
| Hand-rolled FSM | looplab/fsm or qmuntal/stateless | Libraries add overhead for simple transition tables; map[State][]State is idiomatic Go and matches user decision |

**Installation:**
```bash
go get github.com/jackc/pgx/v5
go get github.com/jackc/pgx/v5/pgxpool
go get github.com/jackc/pgx/v5/stdlib
go get github.com/pressly/goose/v3
go get github.com/oklog/ulid/v2
go get github.com/knadh/koanf/v2
go get github.com/knadh/koanf/parsers/toml
go get github.com/knadh/koanf/providers/file
go get github.com/knadh/koanf/providers/env
```

## Architecture Patterns

### Recommended Project Structure
```
tick-engine/
├── cmd/
│   └── tick-engine/          # Main binary entry point
│       └── main.go
├── internal/
│   ├── config/               # Configuration loading and validation
│   │   └── config.go
│   ├── domain/               # Domain entities and state machines
│   │   ├── tenant.go         # Tenant entity + FSM
│   │   ├── schedule.go       # ScheduleDefinition entity
│   │   ├── schedule_state.go # ScheduleState entity + FSM
│   │   ├── occurrence.go     # Occurrence entity + FSM
│   │   ├── job.go            # Job entity + FSM
│   │   ├── run.go            # Run entity + FSM
│   │   ├── lease.go          # Lease entity + FSM
│   │   ├── dead_letter.go    # DeadLetter entity
│   │   ├── audit.go          # AuditLog entry
│   │   ├── id.go             # ULID generation helpers
│   │   ├── errors.go         # Shared error types (ErrInvalidTransition)
│   │   └── state.go          # Shared state machine infrastructure
│   └── storage/
│       ├── postgres/          # PostgreSQL-specific storage
│       │   └── pool.go        # Connection pool initialization (dual pools)
│       └── migrations/        # SQL migration files (embedded)
│           ├── embed.go       # //go:embed directive
│           └── *.sql          # Goose migration files
├── concepts.md
└── go.mod
```

### Pattern 1: State Machine with Transition Tables
**What:** Each entity type defines its states as iota-based string constants and valid transitions as a `map[State][]State`. A shared `Transition()` function validates and executes transitions.
**When to use:** Every entity with lifecycle states (Tenant, ScheduleState, Occurrence, Job, Run, Lease)
**Example:**
```go
// internal/domain/state.go
type State string

// ErrInvalidTransition is returned when a state transition is not allowed
type ErrInvalidTransition struct {
    EntityType string
    From       State
    To         State
}

func (e *ErrInvalidTransition) Error() string {
    return fmt.Sprintf("invalid %s transition: %s -> %s", e.EntityType, e.From, e.To)
}

// ValidateTransition checks if a transition is valid for the given entity type
func ValidateTransition(entityType string, transitions map[State][]State, from, to State) error {
    allowed, ok := transitions[from]
    if !ok {
        return &ErrInvalidTransition{EntityType: entityType, From: from, To: to}
    }
    for _, s := range allowed {
        if s == to {
            return nil
        }
    }
    return &ErrInvalidTransition{EntityType: entityType, From: from, To: to}
}
```

```go
// internal/domain/job.go
const (
    JobStateQueued       State = "queued"
    JobStateRunning      State = "running"
    JobStatePaused       State = "paused"
    JobStateCancelled    State = "cancelled"
    JobStateTimedOut     State = "timed_out"
    JobStateSucceeded    State = "succeeded"
    JobStateFailed       State = "failed"
    JobStateDeadLettered State = "dead_lettered"
)

var JobTransitions = map[State][]State{
    JobStateQueued:    {JobStateRunning, JobStateCancelled, JobStatePaused},
    JobStateRunning:   {JobStateSucceeded, JobStateFailed, JobStateTimedOut, JobStateCancelled},
    JobStatePaused:    {JobStateQueued, JobStateCancelled},
    JobStateFailed:    {JobStateQueued, JobStateDeadLettered},  // queued = retry
    // terminal states: succeeded, cancelled, timed_out, dead_lettered have no outbound transitions
}

type Job struct {
    ID             ulid.ULID
    TenantID       ulid.ULID
    ScheduleID     ulid.ULID
    OccurrenceID   ulid.ULID
    ScheduledTime  time.Time
    Priority       int
    PartitionKey   string
    State          State
    Payload        json.RawMessage
    TimeoutMs      int64
    IdempotencyKey string
    Version        int64
    CreatedAt      time.Time
    UpdatedAt      time.Time
}

func (j *Job) TransitionTo(to State) error {
    if err := ValidateTransition("job", JobTransitions, j.State, to); err != nil {
        return err
    }
    j.State = to
    j.Version++
    j.UpdatedAt = time.Now().UTC()
    return nil
}
```

### Pattern 2: Optimistic Concurrency with Version Field
**What:** Every mutable entity carries a `version` field (int64, starts at 1). On update, the SQL includes `WHERE version = $N` and the application checks rows affected. If 0 rows affected, a concurrent modification occurred.
**When to use:** All mutable entities (schedules, schedule_states, jobs, runs, leases)
**Example:**
```go
// Conceptual SQL pattern (not actual repository code -- that's a later phase)
// UPDATE jobs SET state = $1, version = version + 1, updated_at = $2
// WHERE job_id = $3 AND version = $4
// The domain layer increments version in TransitionTo(); the repository enforces it.
```

### Pattern 3: Dual Connection Pools
**What:** Two separate pgxpool.Pool instances -- one for general queries (larger pool) and one for lease renewals (smaller pool, shorter timeouts). This prevents lease heartbeats from being starved by heavy query load.
**When to use:** Application startup; inject appropriate pool into each service component.
**Example:**
```go
// internal/storage/postgres/pool.go
type Pools struct {
    General *pgxpool.Pool  // For CRUD, queries, migrations
    Lease   *pgxpool.Pool  // For lease heartbeats/renewals -- must never be blocked
}

func NewPools(ctx context.Context, generalDSN, leaseDSN string) (*Pools, error) {
    generalCfg, err := pgxpool.ParseConfig(generalDSN)
    if err != nil {
        return nil, fmt.Errorf("parse general pool config: %w", err)
    }
    generalCfg.MaxConns = 25
    generalCfg.MinConns = 5
    generalCfg.HealthCheckPeriod = 30 * time.Second

    leaseCfg, err := pgxpool.ParseConfig(leaseDSN)
    if err != nil {
        return nil, fmt.Errorf("parse lease pool config: %w", err)
    }
    leaseCfg.MaxConns = 5
    leaseCfg.MinConns = 2
    leaseCfg.HealthCheckPeriod = 10 * time.Second
    leaseCfg.MaxConnIdleTime = 5 * time.Minute

    generalPool, err := pgxpool.NewWithConfig(ctx, generalCfg)
    if err != nil {
        return nil, fmt.Errorf("create general pool: %w", err)
    }
    leasePool, err := pgxpool.NewWithConfig(ctx, leaseCfg)
    if err != nil {
        generalPool.Close()
        return nil, fmt.Errorf("create lease pool: %w", err)
    }
    return &Pools{General: generalPool, Lease: leasePool}, nil
}
```

### Pattern 4: Configuration with TOML + Env Override
**What:** Load defaults from TOML file, then overlay environment variables with TICK_ prefix. Fail fast on missing required values.
**When to use:** Application startup.
**Example:**
```go
// internal/config/config.go
type Config struct {
    DB    DBConfig    `koanf:"db"`
    Lease LeaseConfig `koanf:"lease"`
    Log   LogConfig   `koanf:"log"`
}

type DBConfig struct {
    URL            string        `koanf:"url"`
    MaxConns       int32         `koanf:"max_conns"`
    MinConns       int32         `koanf:"min_conns"`
    LeasePoolURL   string        `koanf:"lease_pool_url"`
    LeaseMaxConns  int32         `koanf:"lease_max_conns"`
    PartitionCount int           `koanf:"partition_count"`
}

func Load(path string) (*Config, error) {
    k := koanf.New(".")

    // Load TOML defaults
    if err := k.Load(file.Provider(path), toml.Parser()); err != nil {
        return nil, fmt.Errorf("load config file: %w", err)
    }

    // Override with TICK_ env vars
    // TICK_DB_URL -> db.url, TICK_LEASE_TTL -> lease.ttl
    k.Load(env.Provider("TICK_", ".", func(s string) string {
        return strings.Replace(
            strings.ToLower(strings.TrimPrefix(s, "TICK_")),
            "_", ".", -1,
        )
    }), nil)

    var cfg Config
    if err := k.Unmarshal("", &cfg); err != nil {
        return nil, fmt.Errorf("unmarshal config: %w", err)
    }

    if err := cfg.Validate(); err != nil {
        return nil, fmt.Errorf("invalid config: %w", err)
    }
    return &cfg, nil
}
```

### Pattern 5: Embedded Migrations with Goose Provider API
**What:** SQL migration files are embedded into the binary via `//go:embed`. Goose Provider API (not global state) manages migration lifecycle.
**When to use:** Application startup and CI/CD.
**Example:**
```go
// internal/storage/migrations/embed.go
package migrations

import "embed"

//go:embed *.sql
var FS embed.FS
```

```go
// Applying migrations programmatically
import (
    "database/sql"
    "github.com/pressly/goose/v3"
    _ "github.com/jackc/pgx/v5/stdlib"  // Register pgx as database/sql driver
)

func RunMigrations(dsn string) error {
    db, err := sql.Open("pgx", dsn)
    if err != nil {
        return err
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

    results, err := provider.Up(context.Background())
    if err != nil {
        return fmt.Errorf("run migrations: %w", err)
    }
    for _, r := range results {
        log.Printf("applied migration %d (%s) in %s", r.Source.Version, r.Source.Path, r.Duration)
    }
    return nil
}
```

### Anti-Patterns to Avoid
- **Storing partition_id on rows:** The user explicitly decided partition assignment is computed at query time from `hash(schedule_id) % partition_count`. Do NOT add a `partition_id` column.
- **Enforcing FSM at DB level:** User decided transitions are enforced in Go only. No CHECK constraints or triggers for state transitions.
- **Using goose global state:** Use the Provider API (`goose.NewProvider()`), not `goose.Up()` with global state.
- **Single connection pool:** Must have separate pools for general queries and lease renewals to prevent starvation.
- **Nullable version fields:** The version field should default to 1 (NOT NULL), not be nullable.

## Discretionary Recommendations

### Timestamp Handling: Use `timestamptz` Everywhere
**Recommendation:** Use `timestamptz` (TIMESTAMP WITH TIME ZONE) for all timestamp columns.
**Rationale:**
- PostgreSQL stores `timestamptz` internally as UTC microseconds -- no separate timezone column needed.
- All arithmetic (comparisons, intervals) works correctly across DST transitions.
- The PostgreSQL wiki [Don't Do This](https://wiki.postgresql.org/wiki/Don't_Do_This) explicitly recommends: "Don't use `timestamp` (without time zone)."
- Schedule timezone is stored separately as a `text` column on `schedule_definitions` (e.g., `"America/New_York"`). The application uses this for computing next fire times, not the DB timestamp type.
- The Go `time.Time` type naturally maps to `timestamptz` via pgx.
**Confidence:** HIGH -- this is universally recommended for multi-timezone scheduling systems.

### Table/Column Naming: snake_case with Singular Table Names
**Recommendation:** Use snake_case for all identifiers. Use singular table names matching the concepts doc (e.g., `tenants`, `jobs`). Keep column names concise but unambiguous.
**Rationale:** The concepts.md already uses this convention. PostgreSQL folds unquoted identifiers to lowercase, so snake_case avoids quoting requirements. The schema has ~10 tables -- concise names are fine.
**Confidence:** HIGH

### Migration File Structure: Logical Groups
**Recommendation:** Use timestamp-prefixed SQL files grouped by logical concern:
```
migrations/
├── 20260221100000_create_tenants.sql
├── 20260221100001_create_schedule_definitions.sql
├── 20260221100002_create_schedule_states.sql
├── 20260221100003_create_occurrences.sql
├── 20260221100004_create_jobs.sql          # includes PARTITION BY HASH
├── 20260221100005_create_runs.sql          # includes PARTITION BY HASH
├── 20260221100006_create_leases.sql
├── 20260221100007_create_dead_letters.sql
├── 20260221100008_create_audit_log.sql     # includes immutability triggers
└── 20260221100009_create_structural_indexes.sql
```
**Rationale:** One table per migration keeps rollbacks granular. Timestamp ordering prevents conflicts. Indexes in a separate final migration for clarity.
**Confidence:** HIGH

### Default Partition Count: 16
**Recommendation:** Default to 16 hash partitions for jobs and runs tables.
**Rationale:** 16 partitions provide good distribution for the target scale (~1000 QPS per node, multiple nodes). Powers of 2 align with common deployment sizes (2, 4, 8, 16 nodes). 16 is large enough to avoid hotspots but small enough to manage. The count is configurable and set at deploy time -- starting with 16 is a safe default that can be tuned.
**Confidence:** MEDIUM -- this is a reasonable starting point; actual optimal count depends on workload characteristics that won't be known until later phases.

## Don't Hand-Roll

| Problem | Don't Build | Use Instead | Why |
|---------|-------------|-------------|-----|
| ULID generation | Custom ID generation | oklog/ulid v2 `ulid.Make()` | Thread-safe, monotonic, handles entropy correctly |
| Connection pooling | Custom pool manager | pgxpool from jackc/pgx | Handles health checks, idle timeouts, connection lifecycle |
| Database migrations | Custom migration runner | pressly/goose v3 Provider API | Handles versioning, locking, rollback, embedded FS |
| Config file + env merge | Custom config loader | knadh/koanf v2 | Handles TOML parsing, env prefix stripping, nested key resolution, struct unmarshaling |
| JSONB marshaling | Custom pgx codec | pgx built-in JSON/JSONB support | Automatically marshals Go structs to/from JSONB via pgx type system |
| FSM library | External FSM dependency | Simple map[State][]State | Transition tables with 5-10 states each don't need library overhead; user decision |

**Key insight:** Every library in the stack is battle-tested with thousands of production deployments. The risk is in schema design decisions, not library choices.

## Common Pitfalls

### Pitfall 1: Schema Divergence Between concepts.md and CONTEXT.md
**What goes wrong:** The `concepts.md` defines one set of states (e.g., occurrence: `due`, `materialized`, `skipped`; job: `queued`, `leased`, `running`, `succeeded`, `failed`, `deadletter`, `canceled`). The CONTEXT.md decisions define richer states (e.g., occurrence: `pending`, `fired`, `skipped_misfire`, `caught_up`, `clamped`; job adds `paused`, `timed_out`, `dead_lettered`; new lease FSM).
**Why it happens:** CONTEXT.md represents the user's refined decisions that supersede the earlier concepts.md draft.
**How to avoid:** CONTEXT.md decisions take precedence. The schema MUST implement the richer state sets from CONTEXT.md. Map each entity's states from CONTEXT.md directly to the DB schema and Go domain layer.
**Warning signs:** Finding states in Go code that match concepts.md but not CONTEXT.md.

### Pitfall 2: Hash Partitioning with Foreign Keys
**What goes wrong:** PostgreSQL hash-partitioned tables cannot be targets of foreign keys from non-partitioned tables. If `jobs` is partitioned but `runs` references `jobs.job_id`, the FK constraint fails.
**Why it happens:** PostgreSQL requires that the referenced table's unique constraint includes all partition key columns.
**How to avoid:** Both `jobs` and `runs` must be partitioned by the same key (schedule_id). For FK references from non-partitioned tables to partitioned tables, either: (a) skip the FK constraint and enforce referential integrity in the application layer, or (b) include the partition key in the FK reference. The cleanest approach for this project: partition `jobs` and `runs` by `schedule_id`, and any FK from a non-partitioned table to a partitioned table is enforced in the application layer only.
**Warning signs:** `ERROR: cannot create foreign key constraint` during migration.

### Pitfall 3: Goose Provider Needs *sql.DB, Not pgxpool
**What goes wrong:** Passing a `*pgxpool.Pool` directly to `goose.NewProvider()` causes a type mismatch. Goose Provider requires `*sql.DB`.
**Why it happens:** Goose uses the `database/sql` interface, not pgx-native connections.
**How to avoid:** Use `pgx/v5/stdlib` to get a `*sql.DB` via `sql.Open("pgx", dsn)` specifically for migrations. This is separate from the pgxpool connections used at runtime.
**Warning signs:** Compilation error on `goose.NewProvider()` call.

### Pitfall 4: Koanf Env Var Key Transformation
**What goes wrong:** Environment variable `TICK_DB_URL` doesn't map to config key `db.url` because the transformation function is wrong.
**Why it happens:** Koanf's env provider requires a callback to strip the prefix and convert `_` to the delimiter (`.`). Getting the transformation wrong silently drops env overrides.
**How to avoid:** Test the transformation function explicitly. `TICK_DB_URL` -> strip `TICK_` -> `DB_URL` -> lowercase -> `db_url` -> replace `_` with `.` -> `db.url`. Be careful that nested keys with underscores (e.g., `lease_ttl`) map correctly to `lease.ttl`, not `lease_ttl`.
**Warning signs:** Config values not overridden by env vars; no error logged because koanf silently ignores unmatched keys.

### Pitfall 5: Audit Log Immutability Not Enforced
**What goes wrong:** The audit_log table is designed to be immutable (append-only), but without enforcement, application bugs or direct DB access could UPDATE or DELETE rows.
**Why it happens:** PostgreSQL doesn't have a native "append-only" table mode.
**How to avoid:** Create triggers that RAISE EXCEPTION on UPDATE or DELETE operations on the audit_log table. The application's DB role should only have INSERT and SELECT privileges on audit_log, not UPDATE or DELETE.
**Warning signs:** `audit_log` rows with `updated_at` values different from `created_at`, or missing rows.

### Pitfall 6: Soft Delete Partial Indexes
**What goes wrong:** Unique constraints on soft-deleted tables don't work correctly without partial indexes. Two active schedules could have conflicting unique fields.
**Why it happens:** PostgreSQL treats NULL as distinct in unique indexes, so `deleted_at IS NULL` rows need a partial unique index.
**How to avoid:** For any unique constraint on a soft-deleteable table, use a partial index: `CREATE UNIQUE INDEX ... WHERE deleted_at IS NULL`.
**Warning signs:** Duplicate active records that should be unique.

### Pitfall 7: pgx JSONB Scanning
**What goes wrong:** Custom Scanner/Valuer interfaces are ignored when scanning JSONB columns in pgx v5. Data is populated via json.Unmarshal instead of custom scanners.
**Why it happens:** Known pgx v5 behavior -- JSONB codec bypasses sql.Scanner interface.
**How to avoid:** Don't rely on custom Scanner interface for JSONB. Instead, scan into the target struct directly (pgx will json.Unmarshal for you) or scan into `[]byte` / `json.RawMessage` for raw access.
**Warning signs:** Custom Scanner methods never called; unexpected data in JSONB fields.

## Code Examples

### ULID Generation Helper
```go
// internal/domain/id.go
package domain

import "github.com/oklog/ulid/v2"

// NewID generates a new ULID. Thread-safe via DefaultEntropy.
func NewID() ulid.ULID {
    return ulid.Make()
}

// MustParseID parses a ULID string, panicking on invalid input.
// Use only for trusted input (e.g., constants, test fixtures).
func MustParseID(s string) ulid.ULID {
    return ulid.MustParse(s)
}

// ParseID parses a ULID string, returning an error on invalid input.
func ParseID(s string) (ulid.ULID, error) {
    return ulid.Parse(s)
}
```

### Hash Partitioned Table DDL
```sql
-- Source: PostgreSQL 18 documentation on hash partitioning
-- 16 partitions, keyed on schedule_id

CREATE TABLE jobs (
    job_id       TEXT         NOT NULL,
    tenant_id    TEXT         NOT NULL,
    schedule_id  TEXT         NOT NULL,
    occurrence_id TEXT        NOT NULL,
    scheduled_time TIMESTAMPTZ NOT NULL,
    priority     INT          NOT NULL DEFAULT 0,
    partition_key TEXT        NOT NULL DEFAULT '',
    state        TEXT         NOT NULL DEFAULT 'queued',
    payload      JSONB,
    timeout_ms   BIGINT       NOT NULL DEFAULT 30000,
    idempotency_key TEXT     NOT NULL,
    version      BIGINT       NOT NULL DEFAULT 1,
    created_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    PRIMARY KEY (job_id, schedule_id)  -- partition key must be in PK
) PARTITION BY HASH (schedule_id);

-- Generate partitions (example for 16)
CREATE TABLE jobs_p00 PARTITION OF jobs FOR VALUES WITH (modulus 16, remainder 0);
CREATE TABLE jobs_p01 PARTITION OF jobs FOR VALUES WITH (modulus 16, remainder 1);
-- ... through p15
CREATE TABLE jobs_p15 PARTITION OF jobs FOR VALUES WITH (modulus 16, remainder 15);
```

### Immutable Audit Log with Trigger Protection
```sql
-- +goose Up
CREATE TABLE audit_log (
    audit_id     TEXT         NOT NULL PRIMARY KEY,
    tenant_id    TEXT         NOT NULL,
    entity_type  TEXT         NOT NULL,
    entity_id    TEXT         NOT NULL,
    action       TEXT         NOT NULL,
    old_state    TEXT,
    new_state    TEXT,
    actor        TEXT         NOT NULL DEFAULT 'system',
    metadata     JSONB,
    created_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- Enforce immutability via triggers
-- +goose StatementBegin
CREATE OR REPLACE FUNCTION prevent_audit_modification()
RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION 'audit_log is immutable: % operations are not permitted', TG_OP;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;
-- +goose StatementEnd

CREATE TRIGGER audit_log_no_update
    BEFORE UPDATE ON audit_log
    FOR EACH ROW EXECUTE FUNCTION prevent_audit_modification();

CREATE TRIGGER audit_log_no_delete
    BEFORE DELETE ON audit_log
    FOR EACH ROW EXECUTE FUNCTION prevent_audit_modification();

-- +goose Down
DROP TRIGGER IF EXISTS audit_log_no_delete ON audit_log;
DROP TRIGGER IF EXISTS audit_log_no_update ON audit_log;
DROP FUNCTION IF EXISTS prevent_audit_modification();
DROP TABLE IF EXISTS audit_log;
```

### Lease Entity with FSM
```go
// internal/domain/lease.go
const (
    LeaseStateAcquired State = "acquired"
    LeaseStateActive   State = "active"
    LeaseStateReleased State = "released"
    LeaseStateExpired  State = "expired"
    LeaseStateFenced   State = "fenced"
)

var LeaseTransitions = map[State][]State{
    LeaseStateAcquired: {LeaseStateActive, LeaseStateReleased, LeaseStateExpired},
    LeaseStateActive:   {LeaseStateReleased, LeaseStateExpired, LeaseStateFenced},
    // terminal: released, expired, fenced
}

type Lease struct {
    ID           ulid.ULID
    TenantID     ulid.ULID
    ResourceType string    // "partition" or "job"
    ResourceID   string
    Holder       string
    State        State
    FencingToken int64
    ExpiresAt    time.Time
    RenewedAt    time.Time
    Version      int64
    CreatedAt    time.Time
    UpdatedAt    time.Time
}
```

### Tenant Entity with Lifecycle States
```go
// internal/domain/tenant.go
const (
    TenantStateActive      State = "active"
    TenantStateSuspended   State = "suspended"
    TenantStateDeactivated State = "deactivated"
)

var TenantTransitions = map[State][]State{
    TenantStateActive:      {TenantStateSuspended, TenantStateDeactivated},
    TenantStateSuspended:   {TenantStateActive, TenantStateDeactivated},
    // terminal: deactivated
}

type Tenant struct {
    ID        ulid.ULID
    Name      string
    State     State
    Version   int64
    CreatedAt time.Time
    UpdatedAt time.Time
}
```

## Entity-State Reconciliation: CONTEXT.md vs concepts.md

The CONTEXT.md decisions refine and expand the states from concepts.md. The following table maps the authoritative states for each entity:

### Schedule States (ScheduleState entity)
| CONTEXT.md (authoritative) | concepts.md equivalent | Notes |
|---|---|---|
| active | active | Same |
| paused | paused | Same |
| disabled | disabled | Same |
| deleted (soft) | deleted | CONTEXT.md adds soft-delete semantics -- reversible |

### Occurrence States
| CONTEXT.md (authoritative) | concepts.md equivalent | Notes |
|---|---|---|
| pending | due | Renamed for clarity |
| fired | materialized | Renamed -- "fired" means job was created |
| skipped_misfire | skipped | More specific -- distinguishes reason |
| caught_up | (new) | catch_up misfire policy outcome |
| clamped | (new) | clamp misfire policy outcome |

### Job States
| CONTEXT.md (authoritative) | concepts.md equivalent | Notes |
|---|---|---|
| queued | queued | Same |
| running | running | Same |
| paused | (new) | Job-level pause support |
| cancelled | canceled | Spelling normalized |
| timed_out | (new) | Distinct from generic failure |
| succeeded | succeeded | Same |
| failed | failed | Same |
| dead_lettered | deadletter | Renamed for consistency |

### Run States
| CONTEXT.md (authoritative) | concepts.md equivalent | Notes |
|---|---|---|
| started | started | Same |
| completed | completed | Same |
| timed_out | timeout | Renamed for consistency |
| aborted | aborted | Same |

### Lease States (NEW -- not in concepts.md)
| CONTEXT.md (authoritative) | Notes |
|---|---|
| acquired | Initial state when lease is claimed |
| active | Lease is actively being used and renewed |
| released | Holder voluntarily gave up the lease |
| expired | TTL elapsed without renewal |
| fenced | Another holder took over via fencing token |

### Tenant States (NEW -- not in concepts.md)
| CONTEXT.md (authoritative) | Notes |
|---|---|
| active | Normal operation |
| suspended | Schedules don't fire; can be reactivated |
| deactivated | Terminal; cannot be reactivated |

## Schema Design Notes

### Key Differences from concepts.md Schema

1. **State column values:** Use the CONTEXT.md states (richer set), not the concepts.md values.
2. **Fencing token on leases:** Add `fencing_token BIGINT NOT NULL` column -- concepts.md mentions fencing tokens in prose but doesn't include them in the schema definition.
3. **Lease state column:** Add `state TEXT NOT NULL` -- concepts.md leases don't have an explicit state field.
4. **Version column on all mutable entities:** User decision requires `version BIGINT NOT NULL DEFAULT 1` on every mutable table.
5. **Soft delete on schedules:** Add `deleted_at TIMESTAMPTZ` to `schedule_definitions` and `schedule_states`.
6. **ULID as TEXT:** Store ULIDs as `TEXT` (26-char Crockford base32). They sort lexicographically, which preserves time ordering in B-tree indexes.
7. **No dependencies/dependency_states tables in Phase 1:** These are Phase 8 concerns. Omit from initial schema.
8. **No retry_policies table in Phase 1:** Retry configuration will likely be embedded in schedule_definitions as JSONB. Defer standalone table to Phase 5.

### Partition Key Considerations

PostgreSQL hash partitioning requires the partition key to be part of the primary key. For `jobs` and `runs`:
- `jobs` PK: `(job_id, schedule_id)` -- schedule_id is the partition key
- `runs` PK: `(run_id, schedule_id)` -- runs must include schedule_id for partition routing

This means all queries that look up a single job or run should include `schedule_id` for partition pruning.

## State of the Art

| Old Approach | Current Approach | When Changed | Impact |
|--------------|------------------|--------------|--------|
| goose global state (`goose.Up()`) | goose Provider API (`goose.NewProvider()`) | v3.16.0 (2023) | No global state; multiple providers possible; cleaner testing |
| pgx v4 | pgx v5 | 2022 | New type system, pgxpool improvements, Go 1.24+ support |
| viper for config | koanf v2 | 2023+ | Lighter dependencies, no global state, better env handling |
| UUID v4 for IDs | ULID or UUID v7 | 2022+ | Time-ordered IDs improve index locality and debugging |
| timestamp (no tz) | timestamptz | Always best practice | Correct DST handling, UTC storage, no data loss |

**Deprecated/outdated:**
- goose v2 and the global `goose.Up()`/`goose.Down()` functions: still work but Provider API is preferred
- pgx v4: still maintained but v5 is the target for new projects

## Open Questions

1. **Schedule_definitions vs schedules table name**
   - What we know: concepts.md uses `schedule_definitions` (separate from `schedule_states`). CONTEXT.md doesn't change this.
   - What's unclear: Whether a simpler name like `schedules` would be clearer since schedule_states already exists as a separate table.
   - Recommendation: Keep `schedule_definitions` to match concepts.md. The explicit `_definitions` suffix clarifies the immutable-definition vs mutable-state split.

2. **ULID storage as TEXT vs BYTEA**
   - What we know: ULIDs are 128 bits (16 bytes binary, 26 chars text). TEXT is human-readable and sorts correctly. BYTEA is more compact (16 bytes vs 26 bytes).
   - What's unclear: Performance impact at scale of TEXT vs BYTEA for millions of rows.
   - Recommendation: Use TEXT. The readability for debugging and query convenience outweighs the ~10 bytes per column overhead. At 1000 QPS with reasonable retention, this is manageable.

3. **Koanf env provider v1 vs v2**
   - What we know: Koanf has both `providers/env` (v1 API with callback function) and `providers/env/v2` (newer API with `env.Opt` struct).
   - What's unclear: Whether v2 env provider is stable enough for production.
   - Recommendation: Use `providers/env` (v1 API) which is well-documented and battle-tested. The callback-based API is sufficient for TICK_ prefix stripping.

4. **Retry policy storage**
   - What we know: concepts.md has a standalone `retry_policies` table. But retry config is per-schedule/per-task and could be JSONB within schedule_definitions.
   - What's unclear: Whether Phase 5 (execution) will need a separate table.
   - Recommendation: For Phase 1, include retry configuration as JSONB fields in schedule_definitions. If Phase 5 needs a standalone table, add it then.

## Sources

### Primary (HIGH confidence)
- [PostgreSQL 18 Documentation - Table Partitioning](https://www.postgresql.org/docs/current/ddl-partitioning.html) - Hash partition DDL syntax, constraints
- [PostgreSQL Wiki - Don't Do This](https://wiki.postgresql.org/wiki/Don't_Do_This) - timestamptz recommendation
- [pgxpool GoDoc](https://pkg.go.dev/github.com/jackc/pgx/v5/pgxpool) - Connection pool API, configuration
- [pressly/goose documentation](https://pressly.github.io/goose/) - Provider API, embedded migrations, annotations
- [oklog/ulid GoDoc](https://pkg.go.dev/github.com/oklog/ulid/v2) - ULID generation API, thread safety
- [knadh/koanf GoDoc](https://pkg.go.dev/github.com/knadh/koanf/v2) - Config loading, env provider, TOML parser

### Secondary (MEDIUM confidence)
- [jackc/pgx GitHub](https://github.com/jackc/pgx) - v5.8.x latest version information
- [pressly/goose GitHub releases](https://github.com/pressly/goose/releases) - v3.26.0 release info
- [knadh/koanf GitHub releases](https://github.com/knadh/koanf/releases) - v2.3.2 release info
- [PostgreSQL Wiki - Audit Trigger](https://wiki.postgresql.org/wiki/Audit_trigger) - Audit trigger patterns
- [pgx JSONB issue #2146](https://github.com/jackc/pgx/issues/2146) - JSONB scanner behavior in pgx v5

### Tertiary (LOW confidence)
- Default partition count of 16: based on general distributed systems practice, not specific PostgreSQL benchmarks for this workload

## Metadata

**Confidence breakdown:**
- Standard stack: HIGH -- all libraries are well-established, versions verified against releases pages
- Architecture: HIGH -- patterns are idiomatic Go, aligned with user decisions
- Schema design: HIGH -- PostgreSQL features (partitioning, partial indexes, timestamptz) are well-documented
- State machine reconciliation: HIGH -- direct comparison between concepts.md and CONTEXT.md
- Pitfalls: HIGH -- most are documented in official sources (pgx JSONB, goose Provider, FK + partitioning)
- Default partition count: MEDIUM -- reasonable estimate but actual optimal depends on workload

**Research date:** 2026-02-21
**Valid until:** 2026-03-21 (stable domain; libraries change slowly)
