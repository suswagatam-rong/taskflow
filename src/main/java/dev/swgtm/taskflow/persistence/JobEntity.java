package dev.swgtm.taskflow.persistence;

import dev.swgtm.taskflow.domain.Job;
import dev.swgtm.taskflow.domain.JobStatus;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.PreUpdate;
import jakarta.persistence.Table;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import java.time.Instant;
import java.util.UUID;

/**
 * JPA entity mapping the {@code jobs} table in PostgreSQL.
 * <p>
 * Translates between flat relational columns and the immutable {@link Job}
 * domain record (with its sealed {@link JobStatus} hierarchy).
 */
@Entity
@Table(
        name = "jobs",
        indexes = {
                @Index(name = "idx_jobs_claimable", columnList = "status, run_at"),
                @Index(name = "idx_jobs_expired_leases", columnList = "status, locked_until")
        }
)
@Getter
@Setter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
public class JobEntity {

    @Id
    private UUID id;

    @Column(nullable = false, length = 100)
    private String type;

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(nullable = false, columnDefinition = "jsonb")
    private String payload;

    @Column(nullable = false, length = 20)
    private String status;

    @Column(name = "idempotency_key", unique = true, length = 100)
    private String idempotencyKey;

    @Column(name = "run_at", nullable = false)
    private Instant runAt;

    @Column(name = "attempt_count", nullable = false)
    private int attemptCount;

    @Column(name = "max_attempts", nullable = false)
    private int maxAttempts;

    @Column(name = "failure_reason", columnDefinition = "text")
    private String failureReason;

    @Column(name = "completed_at")
    private Instant completedAt;

    @Column(name = "locked_by", length = 100)
    private String lockedBy;

    @Column(name = "locked_until")
    private Instant lockedUntil;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    @PreUpdate
    void onUpdate() {
        this.updatedAt = Instant.now();
    }

    /**
     * Converts this database entity into the immutable {@link Job} domain record.
     */
    public Job toDomain() {
        JobStatus domainStatus = switch (status) {
            case "PENDING" -> new JobStatus.Pending();
            case "RUNNING" -> new JobStatus.Running();
            case "COMPLETED" -> new JobStatus.Completed(completedAt);
            case "FAILED" -> new JobStatus.Failed(failureReason);
            case "DEAD_LETTERED" -> new JobStatus.DeadLettered(failureReason);
            default -> throw new IllegalStateException("Unknown job status in database: " + status);
        };

        return new Job(
                id,
                type,
                payload,
                domainStatus,
                idempotencyKey,
                runAt,
                createdAt,
                attemptCount,
                maxAttempts
        );
    }

    /**
     * Creates a new {@link JobEntity} from a {@link Job} domain record.
     */
    public static JobEntity fromDomain(Job job) {
        JobEntity entity = new JobEntity();
        entity.id = job.id();
        entity.type = job.type();
        entity.payload = job.payload();
        entity.idempotencyKey = job.idempotencyKey();
        entity.runAt = job.runAt();
        entity.attemptCount = job.attemptCount();
        entity.maxAttempts = job.maxAttempts();
        entity.createdAt = job.createdAt();
        entity.updatedAt = Instant.now();

        switch (job.status()) {
            case JobStatus.Pending ignored -> entity.status = "PENDING";
            case JobStatus.Running ignored -> entity.status = "RUNNING";
            case JobStatus.Completed c -> {
                entity.status = "COMPLETED";
                entity.completedAt = c.completedAt();
            }
            case JobStatus.Failed f -> {
                entity.status = "FAILED";
                entity.failureReason = f.reason();
            }
            case JobStatus.DeadLettered d -> {
                entity.status = "DEAD_LETTERED";
                entity.failureReason = d.reason();
            }
        }

        return entity;
    }
}
