# Testing Patterns

**Analysis Date:** 2026-02-21

## Status

This repository is currently in the **design phase** with no implementation code present. The `concepts.md` file contains the system architecture and data model specification for a distributed scheduling system. No testing patterns or infrastructure exist yet.

## When Implementation Begins

Testing will be critical for the reliability requirements outlined in `concepts.md`. The following testing approach should be established:

## Test Framework

**Runner:**
- Not yet chosen
- Candidates: Jest, Vitest, Mocha
- Config file: `jest.config.js` or `vitest.config.ts` (to be created)

**Assertion Library:**
- Not yet chosen
- Candidates: Jest built-in, Chai, Expect

**Run Commands:**
```bash
npm test              # Run all tests
npm run test:watch   # Watch mode
npm run test:coverage # Generate coverage report
```

## Test File Organization

**Location:**
- Pattern to be determined
- Recommend: co-located with source files (`*.test.ts` or `*.spec.ts`)
- Alternative: separate `__tests__` or `tests` directory

**Naming:**
- Pattern to be established
- Recommend: `[module].test.ts` or `[module].spec.ts`

**Structure:**
```
src/
├── services/
│   ├── scheduler.ts
│   ├── scheduler.test.ts
│   ├── executor.ts
│   └── executor.test.ts
├── models/
│   ├── job.ts
│   ├── job.test.ts
│   └── occurrence.ts
└── utils/
    ├── timeWheel.ts
    └── timeWheel.test.ts
```

## Test Structure

**Suite Organization:**

Critical test areas from `concepts.md`:

1. **Occurrence Materialization**
   - Deterministic occurrence generation
   - Dedupe key validation
   - Misfire policy application (skip, fire_now, catch_up, next_only, clamp)

2. **Job State Transitions**
   - queued → leased → running → succeeded/failed
   - Retry policy enforcement
   - Dead-letter transition after exhaustion

3. **Dependency Resolution**
   - DAG validation (cycle detection)
   - Dependency modes: all, any, threshold
   - Timeout handling

4. **Lease Management**
   - Lease acquisition and expiration
   - Partition rebalancing
   - Split-brain prevention with fencing tokens

5. **Idempotency**
   - Occurrence dedupe by (schedule_id, scheduled_time)
   - Job idempotency key enforcement
   - Duplicate submission safety

6. **Partition Sharding**
   - Correct partition assignment by hash(tenant_id, schedule_id)
   - Load distribution

**Patterns to establish:**

```typescript
// Recommended pattern structure
describe('ScheduleService', () => {
  let service: ScheduleService;
  let mockDb: any;

  beforeEach(() => {
    // Initialize service and mocks
  });

  afterEach(() => {
    // Cleanup
  });

  describe('materializeOccurrences', () => {
    it('should generate occurrences deterministically', () => {
      // Test implementation
    });

    it('should apply misfire policy correctly', () => {
      // Test implementation
    });
  });
});
```

## Mocking

**Framework:**
- Jest has built-in mocking or use: `sinon`, `testdouble`
- To be chosen during implementation

**Patterns:**

Mocking strategy for critical dependencies:

```typescript
// Mock database layer
const mockDb = {
  schedule: { findById: jest.fn(), update: jest.fn() },
  job: { create: jest.fn(), lease: jest.fn() },
  occurrence: { insert: jest.fn(), dedupe: jest.fn() }
};

// Mock time for testing scheduling logic
jest.useFakeTimers();

// Test with controlled time
jest.setSystemTime(new Date('2026-02-21T10:00:00Z'));
```

**What to Mock:**
- Database operations (queries, transactions)
- External service calls (executors, webhooks)
- Time/clock for scheduler testing
- Network communication

**What NOT to Mock:**
- Core scheduling logic (occurrence generation, dependency resolution)
- Idempotency deduplication
- State machine transitions
- Cryptographic operations

## Fixtures and Factories

**Test Data:**

Factory pattern for test objects:

```typescript
// Test factory for creating schedule definitions
function createScheduleDefinition(overrides = {}) {
  return {
    scheduleId: 'test-schedule-1',
    tenantId: 'test-tenant',
    type: 'cron',
    cronExpr: '0 9 * * MON',
    timezone: 'UTC',
    misfirePolicy: 'skip',
    ...overrides
  };
}

// Factory for test jobs
function createJob(overrides = {}) {
  return {
    jobId: 'job-1',
    tenantId: 'test-tenant',
    state: 'queued',
    partitionKey: 'partition-1',
    ...overrides
  };
}
```

**Location:**
- Recommend: `src/__tests__/fixtures/` or `src/__tests__/factories/`
- Centralized for reuse across test suites

## Coverage

**Requirements:**
- To be determined during implementation planning
- Recommend: minimum 80% overall, 90%+ for critical path:
  - Occurrence materialization
  - Job state transitions
  - Dependency resolution
  - Lease management
  - Idempotency logic

**View Coverage:**
```bash
npm run test:coverage
```

## Test Types

**Unit Tests:**
- Scope: Individual functions and classes
- Focus: Pure business logic (scheduling calculations, state transitions)
- Examples: occurrence generation, dependency resolution, partition hashing

**Integration Tests:**
- Scope: Service interactions with database
- Focus: State transitions, transaction semantics, dedupe safety
- Examples: materialize workflow, job execution pipeline, lease renewal

**E2E Tests:**
- Framework: Not yet chosen (consider: `supertest`, custom harness)
- Scope: Multi-service workflows from schedule creation to job completion
- Examples: Full schedule-to-execution flow, dependency chaining, partition rebalancing

## Common Patterns

**Async Testing:**

Handling async operations (promises, callbacks):

```typescript
// Async/await pattern
it('should create job from occurrence', async () => {
  const job = await scheduler.materializeJob(occurrence);
  expect(job.state).toBe('queued');
});

// Or with callbacks (less preferred)
it('should complete job', (done) => {
  executor.completeRun(jobId, result, (err) => {
    expect(err).toBeNull();
    done();
  });
});
```

**Error Testing:**

```typescript
it('should fail job after max retries', async () => {
  // Set up job with exhausted retries
  const job = { maxAttempts: 3, attempts: 3 };

  expect(() => {
    jobService.retry(job);
  }).toThrow(JobExhaustedError);
});
```

**Database Transaction Testing:**

```typescript
it('should atomically materialize occurrence and create jobs', async () => {
  await db.transaction(async (trx) => {
    await occurrence.insert(trx);
    await jobs.insertBatch(trx);
    // Both operations commit together or rollback together
  });
});
```

---

*Testing analysis: 2026-02-21*
*Note: This codebase is in design phase. Testing infrastructure and patterns will be established during implementation.*
