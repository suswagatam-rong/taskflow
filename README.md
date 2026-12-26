# TaskFlow

A crash-safe, distributed job scheduling and execution engine built with **Java 21**, **Spring Boot 4**, and **PostgreSQL**.

TaskFlow accepts asynchronous jobs over a REST API, persists them durably in PostgreSQL, claims them concurrently across workers using `FOR UPDATE SKIP LOCKED` with time-bounded leases, and executes them on Java **virtual threads** with heartbeats, fencing checks, exponential backoff retries, and dead-lettering.

> See [LEARNING_GUIDE.md](LEARNING_GUIDE.md) for the step-by-step design notes and concepts behind each milestone, and [doc/taskflow-srs-frs-hlpp.md](doc/taskflow-srs-frs-hlpp.md) for the full requirements and project plan.

---

## Architecture

```mermaid
flowchart LR
    Client([API Client]) -->|"POST /api/jobs"| API[JobController / JobService]
    API -->|"INSERT (PENDING) + UNIQUE idempotency_key"| DB[(PostgreSQL<br/>jobs table)]
    Worker["JobWorker<br/>(Virtual Threads)"] -->|"Tx 1: SKIP LOCKED claim + lease"| DB
    Worker -->|"execute (no DB tx)"| Handler[JobHandlerRegistry]
    Worker -.->|"heartbeat renew lease"| DB
    Worker -->|"Tx 2: fenced COMPLETE / retry / DLQ"| DB
    Reaper["Lease Reaper"] -->|"recover expired RUNNING jobs"| DB
```

### Core Guarantees
- **Durable Ingestion & Idempotency:** Jobs are persisted before `201 Created` is returned. Reusing an `idempotencyKey` returns `200 OK` with the original job.
- **Zero-Contention Concurrent Claiming:** Workers claim rows via PostgreSQL `UPDATE ... WHERE id IN (SELECT ... FOR UPDATE SKIP LOCKED) RETURNING *`.
- **Crash Recovery:** Every claim grants a time-bounded lease (`locked_by`, `locked_until`). Running workers renew their lease via a background heartbeat; a periodic reaper recovers abandoned `RUNNING` jobs whose leases expire (requeueing to `PENDING`, or moving to `DEAD_LETTERED` if `attempt_count >= max_attempts`).
- **Fenced State Transitions:** Completion and failure updates check `locked_by` and `attempt_count` so a slow/paused worker can never overwrite a newer owner's state.
- **At-Least-Once Execution:** Because a worker can crash after running a side effect and before committing completion, `JobHandler` implementations should be idempotent.
- **Compiler-Checked Job States:** `JobStatus` is a Java 21 `sealed interface` (`Pending`, `Running`, `Completed`, `Failed`, `DeadLettered`), enabling exhaustive pattern-matching `switch` expressions.

---

## Tech Stack
- **Java 21** (Virtual Threads, Sealed Interfaces, Records, Pattern Matching)
- **Spring Boot 4.1.x** (WebMVC, Data JPA / Hibernate, Security, Actuator)
- **PostgreSQL 16** (Primary store + `SKIP LOCKED` job queue + `jsonb` payloads)
- **Redis 7** (Provisioned in `docker-compose.yml` for planned distributed idempotency caching)
- **Maven Wrapper** (`./mvnw`)

---

## Quick Start

### Prerequisites
- Java 21
- Docker (for PostgreSQL)

### 1. Start Dependencies
Using Docker Compose:
```bash
docker compose up -d
```
*(Or if you already have a PostgreSQL container running on port `5432`, create the isolated database:)*
```bash
docker exec -it postgres psql -U postgres -c "CREATE DATABASE taskflow;"
```

### 2. Run TaskFlow
```bash
./mvnw spring-boot:run
```
By default, TaskFlow connects to:
- `spring.datasource.url=jdbc:postgresql://localhost:5432/taskflow`
- `spring.datasource.username=postgres`
- `spring.datasource.password=password`

Override credentials at runtime via environment variables (e.g., `SPRING_DATASOURCE_PASSWORD=...`).

### 3. Try the API

**Submit a job:**
```bash
curl -i -X POST http://localhost:8080/api/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "type": "SEND_EMAIL",
    "payload": { "to": "user@example.com", "template": "welcome" },
    "idempotencyKey": "email-001"
  }'
```
Returns `201 Created` with `"status": "PENDING"` (and `200 OK` with the existing job if you send the same `idempotencyKey` again).

**Query job status:**
```bash
curl http://localhost:8080/api/jobs/<jobId>
```
Within ~1 second, the background worker claims the job, executes `SendEmailJobHandler`, and transitions it to `"status": "COMPLETED"`.

**Test retry backoff & DLQ:**
Submit a job with an unregistered `type` (e.g., `"DOES_NOT_EXIST"`). It will retry with exponential backoff + jitter up to `maxAttempts` (default `5`), then move to `"DEAD_LETTERED"`.

---

## Configuration Properties

| Property | Default | Description |
| :--- | :--- | :--- |
| `spring.threads.virtual.enabled` | `true` | Enables Java 21 virtual threads |
| `taskflow.worker.poll-interval-ms` | `1000` | Worker polling interval |
| `taskflow.worker.reap-interval-ms` | `30000` | Expired-lease reaper interval |
| `taskflow.worker.batch-size` | `10` | Max jobs claimed per poll |
| `taskflow.worker.lease-seconds` | `300` | Lease duration (heartbeat runs every `lease / 3`) |
| `taskflow.worker.base-backoff-ms` | `1000` | Base delay for exponential backoff |
| `taskflow.worker.max-backoff-ms` | `60000` | Maximum retry backoff delay |

---

## Project Structure

```text
src/main/java/dev/swgtm/taskflow
├── api          # REST controller & request/response DTO records
├── config       # Security configuration (currently permissive for local dev)
├── domain       # Immutable Job record & sealed JobStatus hierarchy
├── persistence  # JobEntity (JPA/jsonb) & JobRepository (SKIP LOCKED, leases, reaper)
├── service      # JobService (submission, idempotency, lookup)
└── worker       # JobWorker, JobHandler, JobHandlerRegistry, SendEmailJobHandler
```

---

## Roadmap
- [x] **Milestone 0:** Java 21 baseline, Docker Compose, PostgreSQL config
- [x] **Milestone 1:** Sealed `JobStatus` domain model, `Job` record, `JobEntity`, `JobRepository`
- [x] **Milestone 2:** REST ingestion API (`POST /api/jobs`, `GET /api/jobs/{id}`) & DB-backed idempotency
- [x] **Milestone 3:** Crash-safe worker engine (`SKIP LOCKED`, leases, heartbeats, fencing, reaper, virtual threads)
- [x] **Hardening:** Separate-TX idempotency race fallback, DB-clock lease expiry, graceful worker shutdown, env-based DB password
- [ ] **Milestone 4:** `job_attempts` history table, `GET /api/jobs` filtering/pagination, `POST /api/jobs/{id}/retry`
- [ ] **Milestone 5:** API Key / JWT security (`CLIENT` vs. `ADMIN`), Micrometer metrics, Testcontainers integration tests, Redis fast-path idempotency

---

## License
See [LICENSE](LICENSE).
