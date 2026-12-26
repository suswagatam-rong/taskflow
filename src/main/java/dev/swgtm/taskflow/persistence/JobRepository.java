package dev.swgtm.taskflow.persistence;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Spring Data JPA repository for {@link JobEntity}.
 * <p>
 * Standard CRUD uses derived JPA methods; PostgreSQL-specific concurrency
 * primitives (SKIP LOCKED, leases, fencing checks, reaper) use native SQL.
 */
public interface JobRepository extends JpaRepository<JobEntity, UUID> {

    Optional<JobEntity> findByIdempotencyKey(String idempotencyKey);

    /**
     * Atomically claims up to {@code batchSize} pending jobs using
     * {@code FOR UPDATE SKIP LOCKED}, increments {@code attempt_count}, and
     * grants a time-bounded lease to {@code workerId}.
     */
    @Query(value = """
            UPDATE jobs
            SET status = 'RUNNING',
                attempt_count = attempt_count + 1,
                locked_by = :workerId,
                locked_until = now() + make_interval(secs => CAST(:leaseSeconds AS double precision)),
                updated_at = now()
            WHERE id IN (
                SELECT id FROM jobs
                WHERE status = 'PENDING' AND run_at <= now()
                ORDER BY run_at
                LIMIT :batchSize
                FOR UPDATE SKIP LOCKED
            )
            RETURNING *
            """, nativeQuery = true)
    List<JobEntity> claimPendingJobs(
            @Param("workerId") String workerId,
            @Param("batchSize") int batchSize,
            @Param("leaseSeconds") long leaseSeconds
    );

    /**
     * Heartbeat: extends the lease for a job still owned by this worker and attempt
     * using PostgreSQL's clock so all workers share a single time source.
     */
    @Modifying
    @Query(value = """
            UPDATE jobs
            SET locked_until = now() + make_interval(secs => CAST(:leaseSeconds AS double precision)),
                updated_at = now()
            WHERE id = :id
              AND status = 'RUNNING'
              AND locked_by = :workerId
              AND attempt_count = :attemptCount
            """, nativeQuery = true)
    int renewLease(
            @Param("id") UUID id,
            @Param("workerId") String workerId,
            @Param("attemptCount") int attemptCount,
            @Param("leaseSeconds") long leaseSeconds
    );

    /**
     * Fenced completion: succeeds only if this worker/attempt still owns the lease.
     */
    @Modifying
    @Query(value = """
            UPDATE jobs
            SET status = 'COMPLETED',
                completed_at = :completedAt,
                failure_reason = NULL,
                locked_by = NULL,
                locked_until = NULL,
                updated_at = now()
            WHERE id = :id
              AND status = 'RUNNING'
              AND locked_by = :workerId
              AND attempt_count = :attemptCount
            """, nativeQuery = true)
    int markCompletedFenced(
            @Param("id") UUID id,
            @Param("workerId") String workerId,
            @Param("attemptCount") int attemptCount,
            @Param("completedAt") Instant completedAt
    );

    /**
     * Fenced failure/retry/DLQ update: succeeds only if this worker/attempt still owns the lease.
     */
    @Modifying
    @Query(value = """
            UPDATE jobs
            SET status = :nextStatus,
                failure_reason = :reason,
                run_at = :nextRunAt,
                locked_by = NULL,
                locked_until = NULL,
                updated_at = now()
            WHERE id = :id
              AND status = 'RUNNING'
              AND locked_by = :workerId
              AND attempt_count = :attemptCount
            """, nativeQuery = true)
    int markFailedFenced(
            @Param("id") UUID id,
            @Param("workerId") String workerId,
            @Param("attemptCount") int attemptCount,
            @Param("nextStatus") String nextStatus,
            @Param("reason") String reason,
            @Param("nextRunAt") Instant nextRunAt
    );

    /**
     * Reaper: recovers abandoned RUNNING jobs whose lease has expired.
     * Requeues to PENDING if attempts remain, or quarantines to DEAD_LETTERED otherwise.
     */
    @Modifying
    @Query(value = """
            UPDATE jobs
            SET status = CASE
                    WHEN attempt_count >= max_attempts THEN 'DEAD_LETTERED'
                    ELSE 'PENDING'
                END,
                failure_reason = 'Worker lease expired (possible crash)',
                locked_by = NULL,
                locked_until = NULL,
                updated_at = now()
            WHERE status = 'RUNNING'
              AND locked_until < now()
            """, nativeQuery = true)
    int reapExpiredLeases();
}
