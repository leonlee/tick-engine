# Roadmap: Tick Engine

## Milestones

- ✅ **v1.0 MVP** — Phases 1-5.1 (shipped 2026-02-24)
- 📋 **v1.1** — Phases 6-9 (planned)

## Phases

<details>
<summary>✅ v1.0 MVP (Phases 1-5.1) — SHIPPED 2026-02-24</summary>

- [x] Phase 1: Schema and Domain Foundation (3/3 plans) — completed 2026-02-21
- [x] Phase 2: Partition Lease Infrastructure (4/4 plans) — completed 2026-02-21
- [x] Phase 3: Schedule Management API (5/5 plans) — completed 2026-02-22
- [x] Phase 3.1: Cross-Phase Integration Wiring (2/2 plans) — completed 2026-02-23 (INSERTED)
- [x] Phase 3.2: v1.0 Integration Polish (1/1 plan) — completed 2026-02-23 (INSERTED)
- [x] Phase 4: Occurrence Materialization (3/3 plans) — completed 2026-02-23
- [x] Phase 5: Job Execution (5/5 plans) — completed 2026-02-24
- [x] Phase 5.1: HandlerRef Persistence Fix (1/1 plan) — completed 2026-02-24 (INSERTED)

**8 phases, 24 plans, 51 tasks, 23/23 requirements**
See: milestones/v1.0-ROADMAP.md for full details

</details>

### 📋 Next Milestone (Planned)

- [ ] **Phase 6: Time Wheel and Dispatch Optimization** - Per-partition memory time wheel with DB promotion, rebuild on rebalance, and sub-second dispatch latency
- [ ] **Phase 7: WebSocket Transport and Control** - Push-hint delivery, executor connection management, control commands, and tenant priority/backpressure
- [ ] **Phase 8: DAG Dependency Resolution** - Runtime dependency enforcement so upstream jobs gate downstream dispatch
- [ ] **Phase 9: Observability and Operations** - Prometheus metrics, structured logging, job history API, and misfire/backpressure instrumentation

## Progress

| Phase | Milestone | Plans Complete | Status | Completed |
|-------|-----------|----------------|--------|-----------|
| 1. Schema and Domain Foundation | v1.0 | 3/3 | Complete | 2026-02-21 |
| 2. Partition Lease Infrastructure | v1.0 | 4/4 | Complete | 2026-02-21 |
| 3. Schedule Management API | v1.0 | 5/5 | Complete | 2026-02-22 |
| 3.1. Cross-Phase Integration Wiring | v1.0 | 2/2 | Complete | 2026-02-23 |
| 3.2. v1.0 Integration Polish | v1.0 | 1/1 | Complete | 2026-02-23 |
| 4. Occurrence Materialization | v1.0 | 3/3 | Complete | 2026-02-23 |
| 5. Job Execution | v1.0 | 5/5 | Complete | 2026-02-24 |
| 5.1. HandlerRef Persistence Fix | v1.0 | 1/1 | Complete | 2026-02-24 |
| 6. Time Wheel and Dispatch Optimization | — | 0/? | Not started | - |
| 7. WebSocket Transport and Control | — | 0/? | Not started | - |
| 8. DAG Dependency Resolution | — | 0/? | Not started | - |
| 9. Observability and Operations | — | 0/? | Not started | - |
