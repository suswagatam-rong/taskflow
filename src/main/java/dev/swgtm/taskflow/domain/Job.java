package dev.swgtm.taskflow.domain;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * Immutable domain record representing an asynchronous unit of work (Job) in TaskFlow.
 */
public record Job(
        UUID id,
        String type,
        String payload,
        JobStatus status,
        String idempotencyKey,
        Instant runAt,
        Instant createdAt,
        int attemptCount,
        int maxAttempts
) {
    public static final int DEFAULT_MAX_ATTEMPTS = 5;

    public Job {
        Objects.requireNonNull(id, "Job ID must not be null");
        Objects.requireNonNull(type, "Job type must not be null");
        Objects.requireNonNull(payload, "Job payload must not be null");
        Objects.requireNonNull(status, "Job status must not be null");
        Objects.requireNonNull(runAt, "runAt timestamp must not be null");
        Objects.requireNonNull(createdAt, "createdAt timestamp must not be null");
        if (maxAttempts < 1) {
            throw new IllegalArgumentException("maxAttempts must be at least 1");
        }
        if (attemptCount < 0) {
            throw new IllegalArgumentException("attemptCount cannot be negative");
        }
    }

    /**
     * Factory method to create a new Job in PENDING status.
     *
     * @param type           Name of the registered job handler (e.g. "SEND_EMAIL")
     * @param payload        JSON string containing job parameters
     * @param idempotencyKey Optional unique key supplied by the client
     * @param runAt          Scheduled execution timestamp (null defaults to Instant.now())
     * @return A new Job instance ready for submission
     */
    public static Job newPending(String type, String payload, String idempotencyKey, Instant runAt) {
        Instant now = Instant.now();
        return new Job(
                UUID.randomUUID(),
                type,
                payload,
                new JobStatus.Pending(),
                idempotencyKey,
                runAt != null ? runAt : now,
                now,
                0,
                DEFAULT_MAX_ATTEMPTS
        );
    }

    /**
     * Returns a new {@link Job} in {@link JobStatus.Running} with {@code attemptCount} incremented by 1.
     */
    public Job markRunning() {
        return new Job(
                id,
                type,
                payload,
                new JobStatus.Running(),
                idempotencyKey,
                runAt,
                createdAt,
                attemptCount + 1,
                maxAttempts
        );
    }

    /**
     * Returns a new {@link Job} in {@link JobStatus.Completed}.
     */
    public Job markCompleted(Instant completedAt) {
        return new Job(
                id,
                type,
                payload,
                new JobStatus.Completed(completedAt),
                idempotencyKey,
                runAt,
                createdAt,
                attemptCount,
                maxAttempts
        );
    }

    /**
     * Returns a new {@link Job} in {@link JobStatus.Failed} scheduled for retry at {@code nextRunAt}.
     */
    public Job markFailed(String reason, Instant nextRunAt) {
        return new Job(
                id,
                type,
                payload,
                new JobStatus.Failed(reason),
                idempotencyKey,
                nextRunAt,
                createdAt,
                attemptCount,
                maxAttempts
        );
    }

    /**
     * Returns a new {@link Job} in {@link JobStatus.DeadLettered}.
     */
    public Job markDeadLettered(String reason) {
        return new Job(
                id,
                type,
                payload,
                new JobStatus.DeadLettered(reason),
                idempotencyKey,
                runAt,
                createdAt,
                attemptCount,
                maxAttempts
        );
    }
}
