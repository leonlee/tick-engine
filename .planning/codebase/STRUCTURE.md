# Codebase Structure

**Analysis Date:** 2026-02-21

## Directory Layout

```
tick-engine/
├── cmd/                           # Service entry points and main functions
│   ├── manager/                   # Manager (control plane) service
│   │   └── main.go (or main.ts)  # Entry point
│   ├── scheduler/                 # Scheduler (data plane) service
│   │   └── main.go (or main.ts)  # Entry point
│   ├── executor/                  # Executor service
│   │   └── main.go (or main.ts)  # Entry point
│   └── resolver/                  # Dependency resolver service
│       └── main.go (or main.ts)  # Entry point
├── src/                           # Shared business logic and libraries
│   ├── api/                       # API handlers (REST/gRPC definitions)
│   │   ├── manager.ts            # Manager API endpoints (Create/Update/Delete/Pause/Resume)
│   │   ├── scheduler.ts          # Scheduler internal APIs (LeaseJobs, EnqueueJobs)
│   │   └── executor.ts           # Executor APIs (StartRun, CompleteRun, Heartbeat)
│   ├── models/                    # Domain models and types
│   │   ├── schedule.ts           # ScheduleDefinition, ScheduleState
│   │   ├── job.ts                # Job, JobState, JobLease
│   │   ├── run.ts                # Run, RunResult, RunState
│   │   ├── occurrence.ts         # Occurrence, dedupe logic
│   │   ├── dependency.ts         # Dependency, DependencyState
│   │   ├── lease.ts              # Lease, fencing logic
│   │   └── tenant.ts             # Tenant, quotas, policies
│   ├── scheduler/                # Scheduler service logic
│   │   ├── loop.ts               # Main scheduler loop (scan → materialize → dispatch)
│   │   ├── occurrence-materializer.ts  # Occurrence creation logic
│   │   ├── misfire-policy.ts     # Misfire policy enforcement (skip/fire_now/catch_up/etc)
│   │   ├── time-wheel.ts         # Memory time wheel (Tier 0)
│   │   ├── partition-manager.ts  # Partition leasing and ownership
│   │   └── hint-broadcaster.ts   # Push hints to executors
│   ├── resolver/                 # Dependency resolver logic
│   │   ├── resolver.ts           # Main dependency resolution engine
│   │   └── dependency-state.ts   # Dependency state transitions
│   ├── executor/                 # Executor service logic
│   │   ├── executor.ts           # Job lease and execution loop
│   │   ├── handler-invoker.ts    # Handler invocation with idempotency
│   │   ├── retry-engine.ts       # Retry policy application
│   │   └── idempotency.ts        # Idempotency key validation and caching
│   ├── storage/                  # Database layer
│   │   ├── db.ts                 # DB client initialization
│   │   ├── migrations/           # Schema migrations
│   │   │   ├── 001_init.sql      # Create all tables (tenants, schedules, jobs, etc)
│   │   │   ├── 002_indexes.sql   # Create indexes for performance
│   │   │   └── ...               # Future migrations
│   │   ├── repositories/         # Data access patterns
│   │   │   ├── schedule-repo.ts  # Query/insert/update schedules and states
│   │   │   ├── job-repo.ts       # Query/insert/update jobs
│   │   │   ├── occurrence-repo.ts # Query/insert occurrences with dedupe
│   │   │   ├── run-repo.ts       # Query/insert/update runs
│   │   │   ├── dependency-repo.ts # Query/insert dependencies and states
│   │   │   ├── lease-repo.ts     # Acquire/renew/release leases
│   │   │   └── audit-repo.ts     # Append audit log entries
│   │   └── transactions.ts       # Transactional wrappers
│   ├── config/                   # Configuration and environment
│   │   ├── config.ts             # Config loading from env/file
│   │   ├── defaults.ts           # Default tuning knobs
│   │   └── schema.ts             # Config validation schema
│   ├── util/                     # Shared utilities
│   │   ├── cron.ts               # Cron expression parser
│   │   ├── time.ts               # Time utilities, UTC preference
│   │   ├── hash.ts               # Partition key hashing
│   │   ├── dedupe.ts             # Dedupe key generation and validation
│   │   ├── validation.ts         # Common validation helpers
│   │   └── errors.ts             # Error types and handling
│   └── logging/                  # Observability
│       ├── logger.ts             # Structured logging
│       ├── metrics.ts            # Metrics collection (due lag, queue depth, etc)
│       └── tracing.ts            # Trace ID propagation
├── pkg/                          # Exported libraries (if this is a framework/library)
│   └── client/                   # Client SDK for consumers
│       └── schedule-client.ts    # User-facing API client
├── test/                         # Tests (co-located with source, or separate)
│   ├── unit/                     # Unit tests
│   ├── integration/              # Integration tests (with real DB)
│   └── fixtures/                 # Test data and factories
├── .planning/
│   └── codebase/                 # Codebase analysis documents
│       ├── ARCHITECTURE.md       # Architecture patterns and layers
│       ├── STRUCTURE.md          # This file
│       ├── CONVENTIONS.md        # Code style (when written)
│       ├── TESTING.md            # Testing patterns (when written)
│       ├── STACK.md              # Tech stack (when written)
│       ├── INTEGRATIONS.md       # External integrations (when written)
│       └── CONCERNS.md           # Tech debt and issues (when written)
├── docs/                         # User and operator documentation
│   ├── user-guide.md             # How to create and manage schedules
│   ├── operator-guide.md         # Deployment, scaling, troubleshooting
│   ├── api-spec.md               # API reference
│   └── tuning.md                 # Performance tuning guide
├── examples/                     # Example applications and integrations
│   ├── simple-task.ts            # Example: one-time task
│   ├── cron-job.ts               # Example: periodic job
│   └── workflow.ts               # Example: jobs with dependencies
├── concepts.md                   # Design document (system requirements and architecture)
├── README.md                     # Project overview
├── go.mod / package.json         # Dependency manifest (language-specific)
├── Makefile / build.sh           # Build and run scripts
└── docker-compose.yml            # Local development environment (DB, services)
```

## Directory Purposes

**cmd/:**
- Purpose: Service entry points; each service runs as a separate binary/process
- Contains: main() functions, CLI argument parsing, dependency injection setup
- Key files: `cmd/*/main.ts` (or .go depending on language choice)

**src/api/:**
- Purpose: HTTP/gRPC endpoint handlers; API contract definitions
- Contains: Request/response types, middleware, route setup
- Key files: `src/api/manager.ts`, `src/api/scheduler.ts`, `src/api/executor.ts`

**src/models/:**
- Purpose: Domain entities and value objects; type definitions
- Contains: Schedule, Job, Run, Occurrence, Dependency, Lease classes/types
- Key files: `src/models/*.ts` for each entity

**src/scheduler/:**
- Purpose: Core scheduling logic: occurrence materialization, time wheel, misfire handling
- Contains: Scheduler loop, partition management, hint broadcasting
- Key files: `src/scheduler/loop.ts`, `src/scheduler/occurrence-materializer.ts`

**src/resolver/:**
- Purpose: Dependency resolution: state tracking, release logic, timeout handling
- Contains: Resolver loop, dependency state machine
- Key files: `src/resolver/resolver.ts`, `src/resolver/dependency-state.ts`

**src/executor/:**
- Purpose: Job execution: leasing, handler invocation, result reporting, retries
- Contains: Executor loop, idempotency enforcement, retry engine
- Key files: `src/executor/executor.ts`, `src/executor/handler-invoker.ts`

**src/storage/:**
- Purpose: Data persistence layer; all database interactions
- Contains: Migrations, repositories for each entity, transactional helpers
- Key files: `src/storage/migrations/`, `src/storage/repositories/*.ts`

**src/config/:**
- Purpose: Configuration management and validation
- Contains: Environment variable loading, config schema, tuning defaults
- Key files: `src/config/config.ts`, `src/config/defaults.ts`

**src/util/:**
- Purpose: Shared utilities not specific to business logic
- Contains: Cron parsing, time utilities, hashing, dedupe key generation
- Key files: `src/util/*.ts`

**src/logging/:**
- Purpose: Observability: logging, metrics, tracing
- Contains: Structured logger setup, metrics collection, trace ID propagation
- Key files: `src/logging/logger.ts`, `src/logging/metrics.ts`

**test/:**
- Purpose: All test files; unit, integration, and fixtures
- Contains: Test suites, test data factories, mock databases
- Key files: `test/**/*.test.ts` or `test/**/*.spec.ts`

**.planning/codebase/:**
- Purpose: Architecture and design reference documents for code generation
- Contains: ARCHITECTURE.md, STRUCTURE.md, CONVENTIONS.md, TESTING.md, STACK.md, INTEGRATIONS.md, CONCERNS.md
- Key files: Generated by `/gsd:map-codebase` command

**docs/:**
- Purpose: End-user and operator documentation
- Contains: User guides, API specs, tuning guides, deployment docs
- Key files: `docs/*.md`

**examples/:**
- Purpose: Reference implementations showing how to use the system
- Contains: Example schedules, jobs, workflows
- Key files: `examples/*.ts` demonstrating common patterns

## Key File Locations

**Entry Points:**
- `cmd/manager/main.ts`: Starts Manager service (port configurable, default 8080)
- `cmd/scheduler/main.ts`: Starts Scheduler service (requires DB and partition config)
- `cmd/executor/main.ts`: Starts Executor service (requires scheduler hints endpoint, job DB access)
- `cmd/resolver/main.ts`: Starts Dependency Resolver service (optional, can be co-located)

**Configuration:**
- `src/config/config.ts`: Load config from environment variables
- `src/config/defaults.ts`: Default tuning knobs (scan_window, promotion_window, tick_size, lease_ttl, batch_size, max_inflight, grace_window)
- `docker-compose.yml`: Database and service setup for local development

**Core Logic:**
- `src/scheduler/loop.ts`: Main scheduler loop (scan due schedules, materialize occurrences, enqueue jobs)
- `src/resolver/resolver.ts`: Dependency resolution engine (track completions, release dependents)
- `src/executor/executor.ts`: Job execution loop (lease, invoke, report, retry)
- `src/storage/repositories/*.ts`: All database queries and mutations

**Testing:**
- `test/unit/scheduler.test.ts`: Unit tests for scheduler logic
- `test/integration/e2e.test.ts`: End-to-end tests with real DB
- `test/fixtures/factories.ts`: Test data builders (ScheduleFactory, JobFactory, etc)

## Naming Conventions

**Files:**
- Domain models: Singular noun (`schedule.ts`, `job.ts`, `run.ts`, not `schedules.ts`)
- Repositories: Singular entity + `-repo` suffix (`schedule-repo.ts`, `job-repo.ts`)
- Utilities: Descriptive noun or verb + purpose (`cron.ts`, `time.ts`, `hash.ts`, `dedupe.ts`)
- Services/loops: `-loop` or `-engine` suffix for main logic (`scheduler-loop.ts`, `retry-engine.ts`)
- Tests: `.test.ts` or `.spec.ts` suffix
- Migrations: Sequential prefix (`001_`, `002_`) + descriptive slug (`001_init.sql`, `002_indexes.sql`)

**Directories:**
- Plural for collections of similar items: `repositories/`, `migrations/`, `examples/`
- Singular for domain concept folders: `src/scheduler/`, `src/executor/`, `src/resolver/`
- kebab-case for all directory names: `src/storage/`, `src/config/`, `src/logging/`

**Code inside files:**
- Classes/Interfaces: PascalCase (`ScheduleDefinition`, `JobLease`, `OccurrenceMaterializer`)
- Functions/Methods: camelCase (`createSchedule`, `materializeOccurrence`, `leaseJob`)
- Constants: UPPER_SNAKE_CASE (`DEFAULT_LEASE_TTL`, `MAX_BATCH_SIZE`)
- Variables: camelCase (`scheduleId`, `nextFireTime`, `partitionKey`)

## Where to Add New Code

**New Feature (e.g., webhook callbacks on job completion):**
- Primary code: `src/api/manager.ts` for webhook registration API; `src/scheduler/webhook-dispatcher.ts` for dispatch logic
- Tests: `test/unit/webhook-dispatcher.test.ts`; `test/integration/webhook.integration.test.ts`
- Migration: `src/storage/migrations/XXX_add_webhooks.sql` for webhook table

**New Component/Module (e.g., rate limiting for a tenant):**
- Implementation: `src/scheduler/rate-limiter.ts` if scheduler-side; `src/executor/rate-limiter.ts` if executor-side
- Tests: `test/unit/rate-limiter.test.ts`
- Storage: Queries in `src/storage/repositories/rate-limit-repo.ts` if DB-backed
- Documentation: Update `docs/user-guide.md` with usage; update `docs/api-spec.md` if API-facing

**Utilities (e.g., timezone validation):**
- Shared helpers: `src/util/timezone.ts`
- Tests: `test/unit/util/timezone.test.ts`
- Exports: Add to `src/util/index.ts` if creating barrel file

**New Repository/Query Pattern:**
- File: `src/storage/repositories/[entity]-repo.ts`
- Pattern: Extends base repository class with typed queries
- Tests: `test/unit/storage/[entity]-repo.test.ts` with mock DB; `test/integration/storage/[entity]-repo.integration.test.ts` with real DB

## Special Directories

**src/storage/migrations/:**
- Purpose: Database schema version control
- Generated: No (manually written)
- Committed: Yes (always)
- Content: SQL migration files with sequential numbering and rollback logic
- Run by: Database initialization on service startup or CI/CD migration step

**test/fixtures/:**
- Purpose: Shared test data, factories, and helper builders
- Generated: No (manually written)
- Committed: Yes (always)
- Content: Builders for each model (ScheduleFactory, JobFactory), mock data sets
- Used by: All test suites to create consistent test objects

**.planning/codebase/:**
- Purpose: Reference architecture and design documents
- Generated: Yes (by `/gsd:map-codebase` command)
- Committed: Yes (always)
- Content: ARCHITECTURE.md, STRUCTURE.md, CONVENTIONS.md, TESTING.md, STACK.md, INTEGRATIONS.md, CONCERNS.md
- Updated: Whenever codebase patterns or structure changes significantly

**examples/:**
- Purpose: Reference implementations and integration examples
- Generated: No (manually written)
- Committed: Yes (always)
- Content: Runnable code demonstrating common patterns (one-time tasks, cron, dependencies)
- Tested: Should be executable and kept up-to-date as API evolves

---

*Structure analysis: 2026-02-21*
