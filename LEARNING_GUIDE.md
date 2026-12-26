# TaskFlow — Interactive Learning Guide & Implementation Journal

> **Goal:** Build a distributed job scheduling engine from scratch using Java and Spring Boot, learning core distributed systems concepts, concurrency patterns, and modern Java features along the way.

---

## 🧭 The Core Mental Model: "The Ledger and the Kitchen"

When building a distributed system, it's easy to get overwhelmed by buzzwords. Keep this simple mental picture in mind:

```txt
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
- [x] **Milestone 1: The Domain Model & Sealed Types**
  - [x] Define `JobStatus` using Java Sealed Interfaces and Records
  - [x] Define the `Job` domain record with factory methods
  - [x] Write unit tests demonstrating exhaustive pattern matching (`JobStatusTest`)
  - [x] Map `Job` to a database entity (`JobEntity`) and Spring Data JPA Repository
- [/] **Milestone 2: The Ingestion API & Idempotency**
  - [x] Build `POST /api/jobs` and `GET /api/jobs/{id}` (`JobController`, `JobService`, DTOs)
  - [x] Implement DB-backed idempotency keys with race-condition protection
  - [x] Add temporary `SecurityConfig` so `/api/**` and `/actuator/**` are accessible
  - [ ] Add Redis fast-path caching for idempotency keys (optional optimization)
- [/] **Milestone 3: The Worker Engine & Concurrency**
  - [x] Add lease columns (`locked_by`, `locked_until`) and expired-lease index to `JobEntity`
  - [x] Implement PostgreSQL `SKIP LOCKED` claim, lease heartbeat, fenced completion/failure, and reaper queries in `JobRepository`
  - [x] Set up Virtual Thread executor, heartbeat, exponential backoff + jitter, and reaper in `JobWorker`
  - [x] Build the `JobHandler` interface, `JobHandlerRegistry`, and sample `SendEmailJobHandler`
  - [ ] Propagate execution context using `ScopedValue` / MDC logging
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
      record Running() implements JobStatus {}
      record Completed(Instant completedAt) implements JobStatus {}
      record Failed(String reason) implements JobStatus {}
      record DeadLettered(String reason) implements JobStatus {}
  }
  ```

### 2. Concept: Compiler-Enforced Exhaustive Pattern Matching

When switching over a `sealed interface`, the Java 21 compiler knows the **exact closed set** of all permitted implementations.

```java
String message = switch (status) {
    case JobStatus.Pending p       -> "Waiting in queue";
    case JobStatus.Running r       -> "Running";
    case JobStatus.Completed c     -> "Finished at " + c.completedAt();
    case JobStatus.Failed f        -> "Failed: " + f.reason();
    case JobStatus.DeadLettered d  -> "Quarantined: " + d.reason();
};
```

- **No `default:` branch needed.**

- If someone adds a new state tomorrow (e.g. `JobStatus.Cancelled`), your code **will not compile** until every `switch` in the codebase explicitly accounts for it. This eliminates an entire class of runtime production bugs.

---

### 3. Concept: Bridging Domain Records to PostgreSQL (`JobEntity` & `JobRepository`)

Why separate `Job` (record) from `JobEntity` (`@Entity`)?

- **Immutability vs. ORM mutability:** Java `record`s are immutable, which is great for business logic, whereas Hibernate/JPA requires mutable classes with a no-arg constructor (`@NoArgsConstructor(access = PROTECTED)`).

- **Flat columns vs. Rich types:** PostgreSQL stores flat columns (`status`, `failure_reason`, `completed_at`). `JobEntity.toDomain()` and `JobEntity.fromDomain()` translate between flat SQL rows and our rich sealed `JobStatus` hierarchy.

- **PostgreSQL `jsonb`:** Adding `@JdbcTypeCode(SqlTypes.JSON)` tells Hibernate to bind the `payload` string as native Postgres `jsonb` instead of `varchar`.

- **Composite Index:** `@Index(name = "idx_jobs_claimable", columnList = "status, run_at")` speeds up the worker polling query that looks for `PENDING` jobs whose `run_at` time has arrived.

### 4. Concept: JPA vs. Hibernate vs. Spring Data JPA

It is easy to confuse these three names because they work together as a stack:

```txt
JobRepository (Spring Data JPA)   ← Eliminates DAO boilerplate (save, findById, etc.)
       │
       ▼
EntityManager (JPA Spec)          ← Standard Jakarta interfaces & annotations (@Entity, @Id)
       │
       ▼
Hibernate ORM (Implementation)    ← The actual ORM engine that generates SQL & maps rows
       │
       ▼
PostgreSQL JDBC Driver            ← Sends SQL over the wire to Postgres
```

- **JPA (Jakarta Persistence API):** Just a **specification** (interfaces and annotations in `jakarta.persistence.*`), not a library that runs SQL by itself.
- **Hibernate:** The **actual ORM** implementing JPA. `spring-boot-starter-data-jpa` bundles Hibernate by default—which is why we used `org.hibernate.annotations.JdbcTypeCode` in `JobEntity` and `spring.jpa.hibernate.ddl-auto=update` in `application.properties`.
- **Spring Data JPA:** Sits on top of JPA/Hibernate so you only write an interface (`JobRepository extends JpaRepository<JobEntity, UUID>`) instead of writing `EntityManager` boilerplate yourself.

### 5. Concept: Spring Data JPA vs. Raw `EntityManager` vs. JDBC (and Complex Queries)

- **Spring Data JPA (`JobRepository`):** 1-line interface methods; Spring generates the implementation at startup.

- **Raw JPA (`EntityManager`):** You manually write JPQL queries, call `em.persist()` / `em.merge()`, and handle empty results. Unlike JDBC, `EntityManager` tracks a **Persistence Context** (1st-level cache + automatic dirty checking inside `@Transactional`).

- **Standard JDBC:** Works directly with SQL strings, `PreparedStatement`, and `ResultSet`—zero magic, zero caching, manual column-by-column mapping.

- **Complex queries — is JPA better than JDBC?** Often **no**!

  - **JPA wins** for standard CRUD, dirty checking, and avoiding repetitive `ResultSet` mapping.

  - **Raw SQL (`@Query(nativeQuery = true)` or Spring `JdbcClient`) wins** for DB-specific features (`FOR UPDATE SKIP LOCKED`, `RETURNING *`), CTEs, window functions, and bulk operations.

  - **Best practice:** Use Spring Data JPA for 80–90% of CRUD, and drop down to native SQL / `JdbcClient` for complex or Postgres-specific queries.

---

## 📝 Learning Journal & Activity Log

| Date | Milestone | Action / Concept Learned | Status |
| :--- | :--- | :--- | :--- |
| 2026-11-29 | Milestone 0 | Updated `pom.xml` to Java 21; Maven compilation passed. | Completed |
| 2026-11-29 | Milestone 0 | Generated `docker-compose.yml` and configured `application.properties`. | Completed |
| 2026-11-29 | Milestone 0 | Explained multi-database Postgres setup and Virtual Threads. | Completed |
| 2026-11-29 | Milestone 1 | Implemented `JobStatus` sealed hierarchy and `Job` domain record. | Completed |
| 2026-11-29 | Milestone 1 | Wrote `JobStatusTest` demonstrating Java 21 pattern matching with switch. | Completed |
| 2026-11-29 | Milestone 1 | Initialized git repo, added `.DS_Store` to `.gitignore`, and committed baseline. | Completed |
| 2026-11-29 | Milestone 1 | Built `JobEntity` (with `jsonb` + `toDomain`/`fromDomain`) and `JobRepository`. | Completed |
| 2026-11-29 | Milestone 1 | Refactored `JobStatus.Running`/`Failed` to avoid two sources of truth for `attemptCount`, and added `markRunning()`/`markCompleted()`/`markFailed()`/`markDeadLettered()` on `Job`. | Completed |
| 2026-11-29 | Deep Dive | Covered JPA vs. Hibernate vs. Spring Data JPA vs. JDBC, and Redis internal architecture. | Completed |
| 2026-11-29 | Milestone 2 | Built `JobController`, `JobService`, DTOs (`SubmitJobRequest`, `JobResponse`), and temporary `SecurityConfig` with DB-backed idempotency. | Completed |
| 2026-12-25 | Milestone 3 Prep | Designed crash-safe job claiming: leases (`locked_until`), heartbeats, reaper recovery, fencing checks, and at-least-once idempotency. | Completed |
| 2026-12-25 | Milestone 3 | Added `locked_by`/`locked_until`, `SKIP LOCKED` claim + heartbeat + fenced updates + reaper in `JobRepository`, `JobHandlerRegistry`, `SendEmailJobHandler`, and virtual-thread `JobWorker`. | Completed |
| 2026-12-26 | Verification & Review | Verified live `POST` (`201`) → `COMPLETED`, idempotent replay (`200`), committed `0e2a993`, and reviewed codebase for Postgres TX abort & clock-skew edge cases. | Completed |
| 2026-12-26 | Hardening | Fixed Postgres `25P02` race via separate `TransactionTemplate` calls, switched leases to DB `now()`, added graceful `awaitTermination`, and parameterized DB env vars. | Completed |

---

## 📖 Module 2: The Ingestion API & Idempotency

### 1. Concept: Why Idempotency Matters

Suppose a client sends `POST /api/jobs` to charge a card or send an email, and the network drops *after* our server saved the job, *before* the `201 Created` response reaches the client. The client retries.

- Without an `idempotencyKey`: we create **two** duplicate jobs!
- With an `idempotencyKey`: we detect the key already exists and return **`200 OK` with the original job** instead of creating a second one.

### 2. Concept: The TOCTOU Race Condition (`check-then-insert`)

If two identical requests arrive at the exact same millisecond:

1. Both call `findByIdempotencyKey("key-1")` → both see `Optional.empty()`.
2. Both try to `INSERT` into PostgreSQL.
3. Because `idempotency_key` has a `UNIQUE` constraint in Postgres, the first wins and the second throws `DataIntegrityViolationException`.
4. **Subtle Postgres Gotcha (Found in Code Review):** Once a statement fails inside a Postgres transaction, the *entire* transaction is marked aborted (`25P02`). Catching `DataIntegrityViolationException` and running `findByIdempotencyKey` inside the **same** `@Transactional` method will fail—the lookup must happen in a **new transaction** (`REQUIRES_NEW` or outside `@Transactional` via `TransactionTemplate`).

---

## 📖 Module 3: Crash-Safe Job Execution (Why `SKIP LOCKED` Isn't Enough)

- **The Problem:** `FOR UPDATE SKIP LOCKED` only locks a row *during* the short claim transaction. Once committed as `RUNNING`, if the worker crashes, the job is stuck in `RUNNING` forever ("zombie job").
- **Ehcache vs. Redis:** Ehcache is **JVM-local** (in-process) — great for single-node hot reads. Redis is **distributed**, so multiple TaskFlow instances share the same idempotency keys and cache state.
- **Two Short Transactions (Never Hold DB Locks During Work):**
  1. **Claim Tx (ms):** `UPDATE ... SET status='RUNNING', attempt_count=attempt_count+1, locked_by=:workerId, locked_until=now() + interval '5 minutes' ... FOR UPDATE SKIP LOCKED RETURNING *` → commit immediately.
  2. **Execute (outside any DB tx):** Run `JobHandler.handle(payload)` while periodically renewing `locked_until` (heartbeat).
  3. **Finish Tx (ms) with Fencing Check:** `UPDATE ... SET status='COMPLETED', ... WHERE id=:id AND locked_by=:workerId AND attempt_count=:attempt`.
- **Reaper Recovery:** Periodically find `status='RUNNING' AND locked_until < now()`. Requeue to `PENDING` if `attempt_count < max_attempts`, else move to `DEAD_LETTERED`.
- **At-Least-Once Delivery:** Exactly-once execution across crashes is impossible if a worker dies after executing a side effect and before committing completion. Make handlers **idempotent** (pass `jobId` as a downstream idempotency key, or use DB unique constraints / `ON CONFLICT DO NOTHING`).
- **Code Review Checklist (Items to Harden):**
  - Use a **separate transaction** for the `DataIntegrityViolationException` fallback lookup in `JobService`.
  - Compute `locked_until` using Postgres `now()` rather than Java `Instant.now()` to avoid multi-node clock skew.
  - Add bounded `awaitTermination` in `JobWorker.shutdown()` for graceful deploys.
  - Move `spring.datasource.password` to `${DB_PASSWORD:password}`.

---

## 🧠 Deep-Dive Reference: Redis Internal Architecture

1. **Execution Model (Event Loop + I/O Multiplexing):**
   - Command execution is **strictly single-threaded** (no locks, no race conditions, atomic commands).
   - Handles 100k+ connections via the **Reactor pattern** over OS I/O multiplexing (`epoll` on Linux, `kqueue` on macOS).
   - **Redis 6+ Threaded I/O:** Socket read/parse and response write can use `io-threads`, while command execution stays single-threaded. Background `BIO` threads handle `UNLINK`, `fsync`, and closing large FDs.
2. **`redisObject` (`robj`) & Dynamic Encodings:**
   - Every value is wrapped in a `robj` (`type`, `encoding`, `lru`, `refcount`, `ptr`).
   - **Strings:** `int` (64-bit integer in `ptr`) / `embstr` (≤44 bytes in one contiguous allocation) / `raw` (SDS: binary-safe, O(1) length, preallocated buffer).
   - **Lists:** `listpack` (compact contiguous byte array) → `quicklist` (doubly-linked list of `listpack`s).
   - **Hashes:** `listpack` → `hashtable` (`dict`).
   - **Sets:** `intset` / `listpack` → `hashtable`.
   - **ZSets:** `listpack` → `skiplist` (O(log N) range queries) + `dict` (O(1) `ZSCORE`).
3. **Incremental Rehashing (`dict`):**
   - Maintains `ht[0]` and `ht[1]`. Resizing migrates 1 bucket per command + cron ticks so the event loop never freezes.
4. **Expiration & Eviction:**
   - **Passive:** Deleted on access if expired in `expires` dict.
   - **Active:** `serverCron` samples random expired keys 10x/sec (bounded by CPU budget).
   - **Eviction:** Approximated LRU/LFU samples `maxmemory-samples` (default 5) random keys instead of maintaining a global linked list.
5. **Persistence:**
   - **RDB:** `BGSAVE` uses OS `fork()` + Copy-on-Write (CoW) to snapshot memory to disk.
   - **AOF:** Logs write commands (`appendfsync always|everysec|no`). `BGREWRITEAOF` compacts history; hybrid mode (`aof-use-rdb-preamble yes`) writes an RDB header + AOF tail.
6. **Clustering & HA:**
   - **Replication:** `PSYNC` with `repl_backlog` circular buffer for partial resyncs.
   - **Sentinel:** Quorum-based automatic failover (`SDOWN` → `ODOWN`).
   - **Cluster:** 16,384 hash slots (`CRC16(key) % 16384`); `{hashtag}` forces co-location.
7. **Atomicity & TaskFlow:**
   - `MULTI/EXEC` (queues commands, **no rollback** on runtime errors), `WATCH` (optimistic CAS), and **Lua scripts / Functions** (fully atomic).
   - In TaskFlow: `SET idemp:<key> <jobId> EX 86400 NX` atomically checks and claims an idempotency key in one O(1) step.
