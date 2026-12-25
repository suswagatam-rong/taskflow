# TaskFlow — Distributed Job Scheduler

## Requirements & Project Plan

**Document status:** Draft v1.3 · Living document, updated as the build progresses (Milestones 0–3 implemented)  
**Date:** December 26, 2026  
**Owner:** Suswagatam  

**Contents**  

- Part 1 — Software Requirements Specification (SRS)  
- Part 2 — Functional Requirements Specification (FRS)  
- Part 3 — High-Level Design (HLD)  
- Part 4 — Low-Level Design (LLD)  
- Part 5 — High-Level Project Plan (HLPP)  
- Part 6 — Agile Backlog: Epics, User Stories & Story Points  

---

## Part 1 — Software Requirements Specification (SRS)

### 1.1 Purpose

This document defines the requirements for **TaskFlow**, a distributed job scheduling and execution platform built with Spring Boot 4 and Java 21 LTS (originally drafted targeting Java 25; aligned to Java 21 LTS for local toolchain compatibility). The project's purpose is to build hands-on, production-shaped practice with advanced Java (virtual threads, sealed types, records, pattern matching; Scoped Values deferred as a preview/Java 25+ upgrade) and advanced Spring Boot (Security, AOP, JPA-based locking, caching, observability) inside one coherent system, rather than a set of disconnected exercises.

### 1.2 Scope

TaskFlow lets a client submit a unit of work ("job") through a REST API. The system persists the job, makes it available to a pool of workers, executes it with configurable retry and backoff, and exposes its status and execution history.

**In scope (v1):** REST API, job persistence and queueing, concurrent execution, retries/DLQ, auth, metrics.  
**Out of scope (v1):** end-user UI, multi-tenant billing, Kafka-backed queue (v2 stretch goal), Structured Concurrency in the core execution path (still a preview feature — see 1.6 and 2.7).  

### 1.3 Definitions & Acronyms

| Term | Meaning |
| --- | --- |
| Job | A unit of work submitted for asynchronous execution |
| Worker | A thread that claims and executes jobs |
| DLQ | Dead Letter Queue — where jobs land after exhausting retries |
| Idempotency key | Client-supplied token that prevents duplicate submission |
| Scoped Value | Immutable, thread-safe context container (JEP 506), used here in place of ThreadLocal |

### 1.4 References

- Spring Boot 4.1 release notes; Spring Framework 7
- *Spring in Action*, 5th ed., Craig Walls
- JEP 409 — Sealed Classes (finalized, JDK 17)
- JEP 444 — Virtual Threads (finalized, JDK 21)
- JEP 506 — Scoped Values (finalized, JDK 25)
- JEP 505 — Structured Concurrency, 5th preview (JDK 25; still in preview through JDK 26/27 — exploratory use only, see 2.7)

### 1.5 Overall Description

**Product perspective** — Standalone backend service, no dependency on an existing system. Runs locally via Docker Compose.

**User classes**

- *API Client* — submits and queries jobs (authenticated)
- *Operator* — monitors health, inspects the DLQ, retries/cancels jobs manually

**Operating environment**

- Java 21 (LTS), Spring Boot 4.1.x (Spring Framework 7)
- PostgreSQL 16 (primary store + `SKIP LOCKED` queue), Redis 7 (planned caching/idempotency fast path)
- Docker Compose locally, GitHub Actions for CI

**Constraints**

- Self-paced, phased build (see Part 5)
- Runs entirely on local infrastructure
- Structured Concurrency (JEP 505) is still a preview API as of JDK 25/26; it's used for exploration only, never for anything the core system depends on

### 1.6 Non-Functional Requirements

| ID | Category | Requirement |
| --- | --- | --- |
| NFR-1 | Performance | Handles ≥100 queued jobs/sec locally with virtual-thread workers |
| NFR-2 | Reliability | No job is lost between submission and a terminal state, even across a worker crash |
| NFR-3 | Scalability | Adding worker instances increases throughput with no code changes |
| NFR-4 | Security | Every mutating endpoint requires authentication; secrets never logged |
| NFR-5 | Observability | Job counts by state, execution latency, and retry counts exposed via Actuator/Micrometer |
| NFR-6 | Testability | Core scheduling logic under unit tests; queue/worker interaction under Testcontainers integration tests |
| NFR-7 | Maintainability | Sealed job-state hierarchy forces compiler-checked handling at every switch site |
| NFR-8 | Observability | Job execution context (job ID, attempt number) reaches log output via Scoped Values, with no explicit parameter threading |

---

## Part 2 — Functional Requirements Specification (FRS)

Each requirement is tagged **Must / Should / Could**.

### 2.1 Job Submission

- **FR-1** (Must) Client submits a job via `POST /api/jobs` with a type, payload, and optional idempotency key.
- **FR-2** (Must) A reused idempotency key returns the original job's status instead of creating a duplicate.
- **FR-3** (Should) Client may schedule a job for future execution via a `runAt` timestamp.

**Example**

```json
// POST /api/jobs
{
  "type": "SEND_EMAIL",
  "payload": { "to": "user@example.com", "template": "welcome" },
  "idempotencyKey": "a1b2c3"
}

// 201 Created
{
  "jobId": "f7e2...",
  "status": "PENDING",
  "createdAt": "2026-09-17T10:15:00Z"
}
```

### 2.2 Job Persistence & Queueing

- **FR-4** (Must) Every submitted job is persisted before the API returns success.
- **FR-5** (Must) Workers claim jobs using row-level locking (`SELECT ... FOR UPDATE SKIP LOCKED`) so no two workers execute the same job.
- **FR-6** (Could) v2: queue backed by Kafka topics instead of, or alongside, the DB table.

### 2.3 Job Execution

- **FR-7** (Must) Workers execute jobs on virtual threads (`spring.threads.virtual.enabled=true`), allowing high concurrency without a large platform-thread pool.
- **FR-8** (Must) Each job type maps to a registered handler — a generic, functional `JobHandler<T>` interface.
- **FR-9** (Must) On handler failure, the job retries with exponential backoff up to a configurable max-attempts.
- **FR-10** (Must) After exhausting retries, the job moves to `DEAD_LETTERED` and is excluded from further automatic execution.
- **FR-18** (Should) Job execution context (job ID, attempt number, trace ID) is propagated through log output via MDC (or Scoped Values if upgraded to Java 25+) rather than explicit parameter threading.
- **FR-20** (Must — added in v1.3) Workers acquire a time-bounded lease (`locked_by`, `locked_until`) on claim, renew it via periodic heartbeats, and use fenced updates (`locked_by` + `attempt_count`) on completion/failure so stale workers cannot overwrite newer state.
- **FR-21** (Must — added in v1.3) A periodic reaper recovers abandoned `RUNNING` jobs whose lease has expired (requeueing to `PENDING` if attempts remain, or `DEAD_LETTERED` otherwise). Handlers must be idempotent because execution is **at-least-once**.

### 2.4 Job Status & History

- **FR-11** (Must) Client queries a job's current state and attempt history via `GET /api/jobs/{id}`.
- **FR-12** (Should) Client lists jobs filtered by state, type, or date range.
- **FR-13** (Should) Operator manually requeues a dead-lettered job via `POST /api/jobs/{id}/retry`.

### 2.5 Auth & Access Control

- **FR-14** (Must) All `/api/**` endpoints require a valid API key or JWT.
- **FR-15** (Should) Two roles: `CLIENT` (submit/query own jobs) and `ADMIN` (full visibility + DLQ management).

### 2.6 Observability & Admin

- **FR-16** (Must) `/actuator/health` and `/actuator/metrics` expose liveness and job-throughput metrics.
- **FR-17** (Could) Minimal admin endpoint returns DLQ contents as JSON — no UI required for v1.

### 2.7 Exploratory / Stretch

- **FR-19** (Could) Prototype Structured Concurrency (JEP 505, preview) for a job type with independent parallel sub-steps and unified cancellation. Gated behind `--enable-preview`; documented as a learning exercise, not depended on by the core execution path.

---

## Part 3 — High-Level Design (HLD)

### 3.1 Architecture Overview

TaskFlow is a single deployable Spring Boot service with two logical halves that share the same database: an **API half** that accepts and reports on jobs, and a **worker half** that claims and executes them. They're one process in v1 (simplest to build and reason about) but are cleanly separated in code so the worker half could be split into its own deployable later without touching the API.

```mermaid
flowchart LR
    Client([API Client]) -->|"submit / query"| API[Spring Boot API Layer]
    API -->|persist / read| DB[(PostgreSQL<br/>jobs table)]
    API -->|idempotency + cache| Redis[(Redis)]
    Security[Spring Security] -.->|authn / authz| API
    Worker[Worker Pool<br/>virtual threads] -->|"SKIP LOCKED claim"| DB
    Worker --> Handler[JobHandler Registry]
    Handler -->|failure| Retry[Retry / Backoff]
    Retry -->|exhausted| DLQ[(Dead-Lettered Jobs)]
    Retry -->|success| DB
    API --> Actuator[Actuator / Micrometer]
    Worker --> Actuator
```

### 3.2 Components

| Component | Responsibility |
| --- | --- |
| API Layer | REST controllers, request validation, idempotency check, DTO mapping |
| Security | API key / JWT authentication, `CLIENT` vs `ADMIN` authorization |
| Persistence | Spring Data JPA repositories, the `SKIP LOCKED` claim query, schema migrations |
| Worker Pool | Polls for claimable jobs, dispatches each onto its own virtual thread |
| JobHandler Registry | Maps a job `type` string to the handler that knows how to run it |
| Retry / AOP | `@Retryable` aspect: backoff scheduling, attempt counting, DLQ transition |
| Observability | Actuator endpoints, Micrometer counters/timers for throughput and retries |

### 3.3 Data Flow

The sequence below covers submission through to a terminal state.

```mermaid
sequenceDiagram
    participant C as API Client
    participant A as API Layer
    participant D as Postgres
    participant W as Worker
    participant H as JobHandler

    C->>A: POST /api/jobs (idempotencyKey)
    A->>D: check idempotency key
    alt key already used
        D-->>A: existing job
        A-->>C: 200 existing job
    else new job
        A->>D: INSERT job (PENDING)
        D-->>A: jobId
        A-->>C: 201 Created
    end

    loop poll every N ms
        W->>D: SELECT FOR UPDATE SKIP LOCKED
        D-->>W: claimed job
    end
    W->>H: execute(job)
    alt success
        H-->>W: result
        W->>D: UPDATE status = COMPLETED
    else failure, attempts remain
        H-->>W: exception
        W->>D: UPDATE status = PENDING, attempt += 1
    else failure, attempts exhausted
        H-->>W: exception
        W->>D: UPDATE status = DEAD_LETTERED
    end
```

### 3.4 Deployment View

Local development runs three containers via Docker Compose: the Spring Boot app, PostgreSQL, and Redis. GitHub Actions builds and runs the test suite (including Testcontainers-based integration tests, which spin up their own throwaway Postgres) on every push. There's no separate deployment target for v1 — the goal is a clean local run, not a cloud rollout.

### 3.5 Key Design Decisions

| Decision | Rationale | Alternative considered |
| --- | --- | --- |
| Postgres + `SKIP LOCKED` queue (v1) | Zero extra infrastructure; job state and queue live in one transactional store | Kafka — deferred to v2 (FR-6) for throughput beyond a single DB |
| Virtual threads over WebFlux | Keeps handler code plain and imperative while still scaling to thousands of concurrent jobs | Reactive (WebFlux) — steeper learning curve, not needed at this scale |
| Scoped Values over ThreadLocal | Immutable, automatically cleaned up, safe to inherit across virtual-thread boundaries | ThreadLocal — leak-prone, awkward lifetime with large numbers of virtual threads |
| Sealed `JobStatus` over enum | Compiler-enforced exhaustiveness; each state can carry different data (e.g., `Failed` carries a reason) | Plain enum — simpler, but loses per-state payload and exhaustiveness checking |
| AOP-based `@Retryable` | Retry policy is declarative and reusable across every handler | Hand-coded retry loop per handler — repetitive and easy to get subtly wrong |

---

## Part 4 — Low-Level Design (LLD)

### 4.1 Package Structure

```txt
dev.swgtm.taskflow
├── api            → JobController + api.dto (SubmitJobRequest, JobResponse records)
├── config         → SecurityConfig (temporary permissive config until Milestone 5)
├── domain         → Job (record + lifecycle transitions), JobStatus (sealed)
├── persistence    → JobEntity (JPA/jsonb/leases), JobRepository (SKIP LOCKED, reaper, fenced updates)
├── service        → JobService (submission, idempotency, lookup)
└── worker         → JobWorker (virtual threads + heartbeat + reaper), JobHandler, JobHandlerRegistry
```
*(Planned in upcoming milestones: `retry`, `security`, `observability`, and `job_attempts` persistence.)*

### 4.2 Domain Model (→ FR-7, NFR-7)

`attemptCount` lives exclusively on `Job` (single source of truth), avoiding drift between `Job` and `JobStatus`.

```java
public sealed interface JobStatus
        permits JobStatus.Pending, JobStatus.Running, JobStatus.Completed,
                JobStatus.Failed, JobStatus.DeadLettered {

    record Pending() implements JobStatus {}
    record Running() implements JobStatus {}
    record Completed(Instant completedAt) implements JobStatus {}
    record Failed(String reason) implements JobStatus {}
    record DeadLettered(String reason) implements JobStatus {}
}

public record Job(
        UUID id,
        String type,
        String payload,          // JSON
        JobStatus status,
        String idempotencyKey,
        Instant runAt,
        Instant createdAt,
        int attemptCount,
        int maxAttempts
) {
    // Factory: Job.newPending(...)
    // Immutable transitions: markRunning(), markCompleted(Instant), markFailed(String, Instant), markDeadLettered(String)
}
```

### 4.3 Database Schema (→ FR-4, FR-5, FR-20, FR-21)

```sql
CREATE TABLE jobs (
    id               UUID PRIMARY KEY,
    type             VARCHAR(100)  NOT NULL,
    payload          JSONB         NOT NULL,
    status           VARCHAR(20)   NOT NULL DEFAULT 'PENDING',
    idempotency_key  VARCHAR(100)  UNIQUE,
    run_at           TIMESTAMPTZ   NOT NULL DEFAULT now(),
    attempt_count    INT           NOT NULL DEFAULT 0,
    max_attempts     INT           NOT NULL DEFAULT 5,
    failure_reason   TEXT,
    completed_at     TIMESTAMPTZ,
    locked_by        VARCHAR(100),
    locked_until     TIMESTAMPTZ,
    created_at       TIMESTAMPTZ   NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ   NOT NULL DEFAULT now()
);

CREATE INDEX idx_jobs_claimable ON jobs (status, run_at);
CREATE INDEX idx_jobs_expired_leases ON jobs (status, locked_until);

-- Planned in Milestone 4:
CREATE TABLE job_attempts (
    id           UUID PRIMARY KEY,
    job_id       UUID REFERENCES jobs(id),
    attempt_no   INT NOT NULL,
    started_at   TIMESTAMPTZ NOT NULL,
    finished_at  TIMESTAMPTZ,
    outcome      VARCHAR(20),      -- SUCCESS / FAILURE
    error        TEXT
);
```

Atomic claim + lease query used by every worker poll (`JobRepository.claimPendingJobs`):

```sql
UPDATE jobs
SET status = 'RUNNING',
    attempt_count = attempt_count + 1,
    locked_by = :workerId,
    locked_until = :lockedUntil,
    updated_at = now()
WHERE id IN (
    SELECT id FROM jobs
    WHERE status = 'PENDING' AND run_at <= now()
    ORDER BY run_at
    LIMIT :batchSize
    FOR UPDATE SKIP LOCKED
)
RETURNING *;
```

*(Heartbeats, fenced completion/failure updates, and the expired-lease reaper are implemented in `JobRepository`.)*

### 4.4 REST API Contract (→ FR-1, FR-11–FR-17)

| Method | Path | Auth | Request | Success | Errors |
| --- | --- | --- | --- | --- | --- |
| POST | /api/jobs | CLIENT | type, payload, idempotencyKey?, runAt? | 201 + Job | 400, 401 |
| GET | /api/jobs/{id} | CLIENT | — | 200 + Job + attempts | 401, 404 |
| GET | /api/jobs | CLIENT | state?, type?, from?, to?, page? | 200 + page of Job | 401 |
| POST | /api/jobs/{id}/retry | ADMIN | — | 200 + Job | 401, 403, 404, 409 |
| GET | /api/admin/dlq | ADMIN | — | 200 + list | 401, 403 |
| GET | /actuator/health | none | — | 200 | — |
| GET | /actuator/metrics | ADMIN | — | 200 | 401, 403 |

### 4.5 Core Interfaces (→ FR-8, FR-6)

```java
public interface JobHandler {
    String jobType();
    void handle(Job job) throws Exception;
}
```

Handlers are auto-registered by `JobHandlerRegistry` via Spring dependency injection (`List<JobHandler>`). Adding a new job type only requires adding a `@Component` implementing `JobHandler`.

*(A `JobQueue` interface abstraction remains a planned stretch goal for FR-6 / Kafka v2; v1 uses `JobRepository` directly inside `JobWorker`.)*

### 4.6 Worker Concurrency Design (→ FR-7, FR-18)

```java
try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
    while (running) {
        List<Job> claimed = jobQueue.claim(batchSize);
        for (Job job : claimed) {
            executor.submit(() ->
                ScopedValue.where(JOB_ID, job.id())
                           .where(ATTEMPT, job.attemptCount())
                           .run(() -> dispatcher.execute(job))
            );
        }
        Thread.sleep(pollInterval);
    }
}
```

Each claimed job gets its own virtual thread. `JOB_ID` and `ATTEMPT` are bound for the lifetime of that one `run()` call, so every log line and downstream method inside `dispatcher.execute(...)` can read them via `.get()` with nothing threaded through as a parameter — and the binding disappears automatically when the job finishes, win or lose.

### 4.7 Retry & Backoff Algorithm (→ FR-9)

```txt
delay = min(baseDelayMs * 2^attempt, maxDelayMs) + jitter(0, baseDelayMs)
```

With `baseDelayMs = 1000`, `maxDelayMs = 60000`, `maxAttempts = 5`, attempts land at roughly 1s, 2s, 4s, 8s, 16s (before the cap), each with a little jitter so retrying jobs don't all wake up in lockstep.

### 4.8 Security Design (→ FR-14, FR-15)

- API keys are stored hashed (BCrypt) in an `api_clients` table; the incoming `X-API-Key` header is hashed and looked up on each request.
- JWTs are supported as an alternative, validated via Spring Security's resource-server support, with a `role` claim of `CLIENT` or `ADMIN`.
- Both paths resolve to a `GrantedAuthority` consumed by method-level `@PreAuthorize("hasRole('ADMIN')")` on admin-only endpoints.

### 4.9 Exploratory: Structured Concurrency Sketch (→ FR-19, preview only)

```java
// Requires --enable-preview (JEP 505). Not part of the core execution path.
Response handle(Job job) throws InterruptedException {
    try (var scope = StructuredTaskScope.open()) {
        var stepA = scope.fork(() -> runStepA(job));
        var stepB = scope.fork(() -> runStepB(job));
        scope.join();                 // waits for both; fails fast if either throws
        return new Response(stepA.get(), stepB.get());
    }
}
```

This is worth prototyping for a job type with genuinely independent sub-steps, purely to learn the model — it isn't wired into the main worker loop.

---

## Part 5 — High-Level Project Plan (HLPP)

Phased for a single developer working part-time. Durations are elastic — sized to be checkpoint-able rather than calendar-committed.

### Phase 0 — Setup (2–3 days)

Repo scaffold, Spring Initializr project (Java 25, Spring Boot 4.1.x), Docker Compose (Postgres + Redis), GitHub Actions skeleton.
**Deliverable:** app boots, connects to Postgres, health check green.

### Phase 1 — Core Domain & Submission API (~1 week)

Sealed `JobStatus` hierarchy, `Job` entity/record, `POST /api/jobs`, `GET /api/jobs/{id}`, idempotency via Redis.
**Deliverable:** a job can be submitted and its status queried.

### Phase 2 — Worker Execution Engine (1.5–2 weeks)

`SKIP LOCKED` claim query, virtual-thread worker pool, Scoped Values for job execution context, generic `JobHandler<T>` registry, retry/backoff, DLQ transition.
**Deliverable:** submitted jobs execute; failures retry; exhausted jobs land in the DLQ; log lines carry job context automatically.

### Phase 3 — Security & AOP (3–5 days)

Spring Security (API key or JWT), role-based access, custom `@Retryable` annotation + AOP aspect (refactoring Phase 2's retry logic onto it).
**Deliverable:** unauthenticated requests rejected; retry behavior is declarative.

### Phase 4 — Observability & Testing (~1 week)

Actuator + Micrometer metrics, Testcontainers integration tests for the claim/execute/retry path.
**Deliverable:** green test suite against a real Postgres container; metrics visible.

### Phase 5 — Polish & Documentation (3–5 days)

README, architecture diagram, one-command Docker Compose startup. Stretch: Kafka queue (FR-6), Structured Concurrency prototype (FR-19).
**Deliverable:** portfolio-ready repository.

---

## Part 6 — Agile Backlog: Epics, User Stories & Story Points

Points use a modified Fibonacci scale (1, 2, 3, 5, 8, 13) representing relative effort and uncertainty, not hours. Epics map directly onto the HLPP phases above, so burning down the backlog tracks the same milestones.

### Epic 0 — Project Setup & Infrastructure

- **US-01** (2) *As a developer, I want a Spring Boot 4 project scaffolded on Java 25, so that I have a working baseline to build on.*
  AC: `./mvnw spring-boot:run` starts the app; `/actuator/health` returns 200.
- **US-02** (3) *As a developer, I want Docker Compose defining Postgres and Redis, so that I can run dependencies locally with one command.*
  AC: `docker compose up` starts both containers; the app connects on startup.
- **US-03** (2) *As a developer, I want a GitHub Actions workflow that builds and tests on every push, so that regressions are caught early.*
  AC: Workflow runs the test suite on push/PR; status badge shows in the README.

**Epic total: 7 points**

### Epic 1 — Job Submission & Domain Model

- **US-04** (5) *As an API client, I want to submit a job via `POST /api/jobs`, so that I can request asynchronous work.*
  AC: Valid request → 201 with `jobId` and status `PENDING`; invalid payload → 400.
- **US-05** (5) *As an API client, I want to pass an idempotency key, so that a retried submission doesn't create a duplicate job.*
  AC: Reusing a key within its TTL returns the original job, not a new one.
- **US-06** (3) *As an API client, I want to schedule a job for a future time, so that I can defer execution.*
  AC: A job with `runAt` in the future isn't claimed by workers until that time passes.
- **US-07** (3) *As a developer, I want the job-state model expressed as a sealed type, so that every status transition is exhaustively handled at compile time.*
  AC: `JobStatus` is a sealed interface; a `switch` over it fails to compile if a case is missing.

**Epic total: 16 points**

### Epic 2 — Job Persistence & Queueing

- **US-08** (3) *As the system, I want every submitted job persisted before the API responds, so that no accepted job can be silently lost.*
  AC: A DB failure during save returns 5xx and leaves no partial job row.
- **US-09** (8) *As a worker, I want to claim jobs using `SKIP LOCKED`, so that two workers never process the same job twice.*
  AC: Two workers polling concurrently never claim the same row (verified by a concurrency test).
- **US-10** (3) *As a developer, I want the queue abstracted behind an interface, so that swapping in a Kafka-backed implementation later doesn't touch calling code.* (stretch)
  AC: `JobQueue` is an interface with a single Postgres implementation; no caller references the implementation type directly.

**Epic total: 14 points**

### Epic 3 — Worker Execution Engine

- **US-11** (8) *As a worker, I want to execute jobs on virtual threads, so that thousands of in-flight jobs don't exhaust platform threads.*
  AC: A load test with 1,000 concurrent long-running jobs doesn't starve the platform thread pool.
- **US-12** (5) *As a developer, I want job types mapped to handlers via a generic `JobHandler<T>` interface, so that adding a job type doesn't touch the dispatch logic.*
  AC: Registering a new handler class is the only step needed to support a new job type.
- **US-13** (5) *As the system, I want failed jobs retried with exponential backoff, so that transient failures resolve without manual intervention.*
  AC: A handler that fails twice then succeeds ends `COMPLETED` with 3 recorded attempts.
- **US-14** (3) *As an operator, I want jobs that exhaust retries moved to a dead-letter state, so that they stop consuming worker capacity while staying inspectable.*
  AC: After max-attempts, job status is `DEAD_LETTERED` with no further automatic execution.
- **US-25** (3) *As a developer, I want job execution context propagated via Scoped Values instead of ThreadLocal, so that context is immutable, automatically cleaned up, and safe across virtual threads.*
  AC: Log lines from job execution include job ID and attempt number without either being passed as an explicit method parameter.
- **US-26** (5, preview/stretch) *As a developer, I want to prototype Structured Concurrency for a job with independent parallel sub-steps, so that I understand the model even though it isn't stable enough to depend on yet.*
  AC: A `StructuredTaskScope` demo runs behind `--enable-preview`, documented as exploratory and outside the core execution path.

**Epic total: 29 points**

### Epic 4 — Job Status & History

- **US-15** (3) *As an API client, I want to query a job's current status and attempt history, so that I can track its progress.*
  AC: `GET /api/jobs/{id}` returns state plus a list of past attempts with timestamps and outcomes.
- **US-16** (3) *As an API client, I want to list jobs filtered by state, type, or date range, so that I can audit activity without scanning every job.*
  AC: Query params narrow results correctly; an unfiltered call is paginated.
- **US-17** (2) *As an operator, I want to manually requeue a dead-lettered job, so that I can recover from a fixed downstream issue without asking the client to resubmit.*
  AC: `POST /api/jobs/{id}/retry` resets the attempt count and returns the job to `PENDING`.

**Epic total: 8 points**

### Epic 5 — Security & Access Control

- **US-18** (5) *As the system, I want every mutating endpoint to require authentication, so that jobs can't be submitted or altered by unauthenticated callers.*
  AC: Requests without a valid API key/JWT get 401 on every POST/PUT endpoint.
- **US-19** (3) *As an operator, I want an ADMIN role with broader visibility than CLIENT, so that I can manage the DLQ without granting that power to every caller.*
  AC: A CLIENT-scoped token gets 403 on admin-only endpoints; an ADMIN token succeeds.
- **US-20** (5) *As a developer, I want retry behavior expressed as a custom `@Retryable` annotation via AOP, so that retry policy is declarative instead of hand-coded in every handler.*
  AC: Adding `@Retryable(maxAttempts=3)` to a handler method applies backoff with no code inside the method.

**Epic total: 13 points**

### Epic 6 — Observability & Admin

- **US-21** (2) *As an operator, I want Actuator health and metrics endpoints exposed, so that I can monitor the system without a custom dashboard.*
  AC: `/actuator/health` returns `UP`; `/actuator/metrics` includes job throughput and retry counters.
- **US-22** (2) *As an operator, I want a JSON view of the current DLQ contents, so that I can triage failures without querying the database directly.*
  AC: An admin-only endpoint returns dead-lettered jobs with failure reason and attempt count.

**Epic total: 4 points**

### Epic 7 — Testing & Documentation

- **US-23** (8) *As a developer, I want integration tests against a real Postgres container, so that the claim/execute/retry path is verified against real locking behavior, not a mock.*
  AC: A Testcontainers-based suite covers concurrent claim, retry exhaustion, and idempotent resubmission.
- **US-24** (3) *As a future contributor — or interviewer — I want a README with setup steps and an architecture diagram, so that the project is understandable without reading all the code.*
  AC: A clean checkout is running locally within the documented steps, no tribal knowledge required.

**Epic total: 11 points**

### Backlog Summary

| Epic | Stories | Points |
| --- | --- | --- |
| 0 — Setup & Infrastructure | 3 | 7 |
| 1 — Job Submission & Domain Model | 4 | 16 |
| 2 — Persistence & Queueing | 3 | 14 |
| 3 — Worker Execution Engine | 6 | 29 |
| 4 — Job Status & History | 3 | 8 |
| 5 — Security & Access Control | 3 | 13 |
| 6 — Observability & Admin | 2 | 4 |
| 7 — Testing & Documentation | 2 | 11 |
| **Total** | **26** | **102** |

### Suggested Sprint Mapping

Assuming roughly 15–18 points/week at a part-time, solo pace:

| Sprint | HLPP Phase | Epics | Points |
| --- | --- | --- | --- |
| Sprint 0 | Phase 0 | Epic 0 | 7 |
| Sprint 1 | Phase 1 | Epic 1 | 16 |
| Sprint 2–3 | Phase 2 | Epic 2, Epic 3 | 43 |
| Sprint 4 | Phase 3 | Epic 5 | 13 |
| Sprint 5 | Phase 4 | Epic 4, Epic 6 | 12 |
| Sprint 6 | Phase 5 | Epic 7 | 11 |

That lines up with the ~5–6 week estimate from Part 5 — the points are just a finer-grained way to track the same plan.

---

*This is a living document — scope, phase boundaries, and story points are expected to shift as the build progresses.*
