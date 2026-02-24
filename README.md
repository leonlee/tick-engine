# Tick Engine

A distributed scheduling system built in Go that supports cron, one-time, and interval schedules with multi-tenant isolation, partition-based leasing, at-least-once job execution with configurable retries, and dead-letter handling. Runs as a standalone service with PostgreSQL as the durable store.

## Features

- Multi-tenant isolation with per-tenant quotas and resource policies
- Cron, one-time, and interval schedule types with timezone support
- Horizontal scale-out via partition-based leasing with heartbeats and fencing tokens
- Configurable failure policies per task: retry with backoff, fail fast, dead-letter
- Misfire policies: skip, fire_now, catch_up, next_only, clamp (with grace window)
- Dead-letter queue with inspection and replay
- DAG cycle detection at schedule definition time
- Idempotent occurrence materialization and job execution via dedupe keys
- Optimistic version checks on schedule updates, compare-and-swap on job state transitions
- Audit logging for schedule changes and manual interventions

## Requirements

- Go 1.25+
- PostgreSQL

## Getting Started

Build the project:

```sh
go build -o tick-engine ./cmd/...
```

Run the server:

```sh
./tick-engine
```

Note: Requires a `config.toml` configuration file and a running PostgreSQL instance.

## Configuration

The application reads configuration from `config.toml` in the project root. Settings can be overridden with environment variables.

## License

MIT -- see [LICENSE](LICENSE).
