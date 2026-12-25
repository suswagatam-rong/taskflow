package dev.swgtm.taskflow.api.dto;

import dev.swgtm.taskflow.domain.Job;
import dev.swgtm.taskflow.domain.JobStatus;

import java.time.Instant;
import java.util.UUID;

/**
 * Response DTO returned when submitting or querying a job.
 */
public record JobResponse(
        UUID jobId,
        String type,
        String status,
        String failureReason,
        Instant completedAt,
        Instant runAt,
        Instant createdAt,
        int attemptCount,
        int maxAttempts
) {
    public static JobResponse fromDomain(Job job) {
        String statusName;
        String failureReason = null;
        Instant completedAt = null;

        switch (job.status()) {
            case JobStatus.Pending ignored -> statusName = "PENDING";
            case JobStatus.Running ignored -> statusName = "RUNNING";
            case JobStatus.Completed c -> {
                statusName = "COMPLETED";
                completedAt = c.completedAt();
            }
            case JobStatus.Failed f -> {
                statusName = "FAILED";
                failureReason = f.reason();
            }
            case JobStatus.DeadLettered d -> {
                statusName = "DEAD_LETTERED";
                failureReason = d.reason();
            }
        }

        return new JobResponse(
                job.id(),
                job.type(),
                statusName,
                failureReason,
                completedAt,
                job.runAt(),
                job.createdAt(),
                job.attemptCount(),
                job.maxAttempts()
        );
    }
}
