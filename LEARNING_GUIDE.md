# TaskFlow — Interactive Learning Guide & Implementation Journal

> **Goal:** Build a distributed job scheduling engine from scratch using Java and Spring Boot, learning core distributed systems concepts, concurrency patterns, and modern Java features along the way.

---

## 🧭 The Core Mental Model: "The Ledger and the Kitchen"

When building a distributed system, it's easy to get overwhelmed by buzzwords. Keep this simple mental picture in mind:

```
[ Client / Producer ]
        │
        ▼ (1) POST /api/jobs (Order placed)
┌───────────────────────────────────────────────┐
│              THE CASH REGISTER (API)          │
│ - Accepts the order                           │
│ - Writes it to the ledger                     │
│ - Hands back a receipt (Job ID: #101)         │
└───────────────────────┬───────────────────────┘
                        │ (2) Persist
                        ▼
┌───────────────────────────────────────────────┐
│            THE ORDER BOARD (Database)         │
│ - PostgreSQL table 'jobs'                     │
│ - Single source of truth                      │
│ - Status: PENDING, RUNNING, COMPLETED...      │
└───────────────────────┬───────────────────────┘
                        │ (3) Poll with SKIP LOCKED
                        ▼
┌───────────────────────────────────────────────┐
│             THE KITCHEN (Worker Pool)         │
│ - Chef 1 (Virtual Thread) claims Job #101     │
│ - Chef 2 (Virtual Thread) skips to Job #102   │
│ - Executes the work                           │
│ - If failed: retry with backoff               │
│ - If exhausted: move to Dead Letter Queue     │
└───────────────────────────────────────────────┘
```

1. **Ingestion (The API):** Take the job, record it immediately, and return `201 Created` with a `jobId`. Do *not* wait for execution.
2. **Storage (The Queue):** In v1, the database *is* the queue. Using PostgreSQL's `FOR UPDATE SKIP LOCKED`, multiple workers can safely pull work without stepping on each other.
3. **Execution (The Workers):** Lightweight Virtual Threads pick up jobs, pass context via Scoped Values, execute handlers, and handle retries or dead-lettering.

---

## 🗺️ Milestone Roadmap & Progress Tracker

- [x] **Milestone 0: Baseline & Environment Setup**
  - [x] Align Java version to 21 LTS in `pom.xml` (Maven compile succeeds!)
  - [x] Create `docker-compose.yml` for Postgres & Redis
  - [x] Configure `application.properties` with PostgreSQL datasource & Virtual Threads
  - [x] Initialize `taskflow` database in PostgreSQL
- [/] **Milestone 1: The Domain Model & Sealed Types**
  - [x] Define `JobStatus` using Java Sealed Interfaces and Records
  - [x] Define the `Job` domain record with factory methods
  - [x] Write unit tests demonstrating exhaustive pattern matching (`JobStatusTest`)
  - [ ] Map `Job` to a database entity (`JobEntity`) and Spring Data JPA Repository
- [ ] **Milestone 2: The Ingestion API & Idempotency**
  - [ ] Build `POST /api/jobs` and `GET /api/jobs/{id}`
  - [ ] Implement idempotency keys to prevent duplicate job creation
- [ ] **Milestone 3: The Worker Engine & Concurrency**
  - [ ] Implement PostgreSQL `SKIP LOCKED` query in Spring Data JPA
  - [ ] Set up Virtual Thread executor for workers
  - [ ] Build the generic `JobHandler<T>` registry
  - [ ] Propagate execution context using `ScopedValue`
- [ ] **Milestone 4: Resilience, Retries & Dead Letter Queue (DLQ)**
  - [ ] Implement exponential backoff with jitter
  - [ ] Track attempt history in `job_attempts` table
  - [ ] Move exhausted jobs to `DEAD_LETTERED`
  - [ ] Create manual retry endpoint for operators
- [ ] **Milestone 5: Observability, Security & Production Polish**
  - [ ] Add API key authentication (`CLIENT` vs `ADMIN`)
  - [ ] Instrument custom Micrometer metrics for Actuator
  - [ ] Test concurrent workers using Testcontainers

---

## 📖 Module 0: Baseline & Environment Setup

### 1. Concept: The Java Toolchain Alignment

- **The Problem:** The Initializr template targeted Java 25, but the system had Java 21 LTS installed. Maven failed because `javac` did not recognize `--release 25`.

- **The Solution:** We updated `<java.version>21</java.version>`. Java 21 LTS has finalized Virtual Threads (JEP 444), Pattern Matching for `switch` (JEP 441), Record Patterns (JEP 440), and Sealed Classes (JEP 409).
- **Takeaway:** Always ensure your project build descriptor (`pom.xml`) matches the JDK installed in your local developer environment.

---

### 2. Concept: Multi-Tenancy in a Single PostgreSQL Instance

- **Can you share one Postgres container across multiple projects?**
  Yes! A single PostgreSQL server instance can host dozens of independent databases. Each database has its own schemas, tables, and permissions.

- **Why not dump TaskFlow tables into `mydb`?**
  Keeping a separate `taskflow` database prevents table name collisions and keeps this project's migrations isolated.
- **The Command:**

  ```bash
  docker exec -it postgres psql -U postgres -c "CREATE DATABASE taskflow;"
  ```

---

### 3. Concept: Dockerfile vs. Docker Compose (Why did we use Compose?)

| Feature | `Dockerfile` | `docker-compose.yml` |
| :--- | :--- | :--- |
| **What is it?** | A **recipe** to build a single container image. | A **conductor's score** to run multiple containers together. |
| **Analogy** | Blueprint for a single appliance (e.g., a refrigerator). | Blueprint for the entire kitchen (refrigerator + oven + sink + wiring). |
| **Source** | You write it to package *your own custom code* (e.g. `TaskflowApplication.java` -> JAR). | Uses existing, pre-built images from Docker Hub (`postgres:16`, `redis:7`) or builds local ones. |
| **Output** | An **Image** (`docker build -t taskflow:v1 .`). | A set of **running Containers, Networks, and Volumes** (`docker compose up`). |

#### Why did we not need a Dockerfile right now?

1. We did not need to invent PostgreSQL or Redis from scratch. The PostgreSQL and Redis open-source teams have already written their Dockerfiles and published official images on Docker Hub.
2. `docker-compose.yml` simply tells Docker: *"Pull down the official Postgres and Redis images, give them persistent storage volumes, map their ports, and run them side-by-side."*
3. **When will we write a Dockerfile?** Later, when we want to package **our own Spring Boot app** into a container so someone can run TaskFlow without having Java installed on their machine!

---

### 4. Concept: What is `spring.threads.virtual.enabled=true`?

In standard Spring Boot (prior to Java 21 / Virtual Threads):

- Every incoming HTTP request or background task takes 1 **platform thread** (an OS thread, consuming ~1MB of memory).
- If 200 requests block on database queries or slow APIs, 200 platform threads sit idle waiting, exhausting the OS thread pool.

With `spring.threads.virtual.enabled=true`:

- Spring Boot switches Tomcat's request handler and `@Async` tasks to **Virtual Threads** (Project Loom).
- Virtual threads are managed by the JVM, cost a few hundred bytes of memory, and automatically yield whenever they block on I/O.
- Result: You can handle tens of thousands of concurrent requests/jobs with normal, simple imperative code.

---

## 📖 Module 1: The Domain Model & Sealed Types

### 1. Concept: Why Sealed Interfaces + Records > Enums

In older Java, a state machine was almost always an `enum`:

```java
public enum JobStatus { PENDING, RUNNING, COMPLETED, FAILED, DEAD_LETTERED }
```

**Why this falls short in real systems:**

- A status is rarely just a label. It has **associated context**:
  - If `RUNNING` → what attempt is it? (`attempt: 2`)
  - If `COMPLETED` → when did it finish? (`completedAt: 2026-11-29T07:10:00Z`)
  - If `FAILED` or `DEAD_LETTERED` → *why* did it fail? (`reason: "Connection timeout"`)
- An `enum` forces you to either stuff all these nullable fields onto the main `Job` object (polluting it), or lose that information entirely.
- **The Java 21 Solution:**

  ```java
  public sealed interface JobStatus permits
      JobStatus.Pending, JobStatus.Running, JobStatus.Completed,
      JobStatus.Failed, JobStatus.DeadLettered {

      record Pending() implements JobStatus {}
      record Running(int attempt) implements JobStatus {}
      record Completed(Instant completedAt) implements JobStatus {}
      record Failed(int attempt, String reason) implements JobStatus {}
      record DeadLettered(String reason) implements JobStatus {}
  }
  ```

### 2. Concept: Compiler-Enforced Exhaustive Pattern Matching

When switching over a `sealed interface`, the Java 21 compiler knows the **exact closed set** of all permitted implementations.

```java
String message = switch (status) {
    case JobStatus.Pending p       -> "Waiting in queue";
    case JobStatus.Running r       -> "Attempt #" + r.attempt();
    case JobStatus.Completed c     -> "Finished at " + c.completedAt();
    case JobStatus.Failed f        -> "Failed on attempt " + f.attempt() + ": " + f.reason();
    case JobStatus.DeadLettered d  -> "Quarantined: " + d.reason();
};
```

- **No `default:` branch needed.**

- If someone adds a new state tomorrow (e.g. `JobStatus.Cancelled`), your code **will not compile** until every `switch` in the codebase explicitly accounts for it. This eliminates an entire class of runtime production bugs.

---

## 📝 Learning Journal & Activity Log

| Date | Milestone | Action / Concept Learned | Status |
| :--- | :--- | :--- | :--- |
| 2026-11-29 | Milestone 0 | Updated `pom.xml` to Java 21; Maven compilation passed. | Completed |
| 2026-11-29 | Milestone 0 | Generated `docker-compose.yml` and configured `application.properties`. | Completed |
| 2026-11-29 | Milestone 0 | Explained multi-database Postgres setup and Virtual Threads. | Completed |
| 2026-11-29 | Milestone 1 | Implemented `JobStatus` sealed hierarchy and `Job` domain record. | Completed |
| 2026-11-29 | Milestone 1 | Wrote `JobStatusTest` demonstrating Java 21 pattern matching with switch. | Completed |
