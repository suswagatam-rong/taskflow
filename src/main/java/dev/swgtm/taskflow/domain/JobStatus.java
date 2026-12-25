package dev.swgtm.taskflow.domain;

import java.time.Instant;

/**
 * Represents the lifecycle state of a Job in TaskFlow.
 * <p>
 * Implemented as a sealed interface so the compiler enforces exhaustive
 * handling in pattern-matching switch expressions without needing a default branch.
 */
public sealed interface JobStatus permits
        JobStatus.Pending,
        JobStatus.Running,
        JobStatus.Completed,
        JobStatus.Failed,
        JobStatus.DeadLettered {

    /**
     * Job is waiting in the queue to be claimed by a worker.
     */
    record Pending() implements JobStatus {}

    /**
     * Job has been claimed by a worker and is actively executing.
     */
    record Running() implements JobStatus {}

    /**
     * Job has successfully finished execution.
     *
     * @param completedAt Timestamp when execution finished
     */
    record Completed(Instant completedAt) implements JobStatus {}

    /**
     * Job failed its current execution attempt and is awaiting retry backoff.
     *
     * @param reason Explanation or error message
     */
    record Failed(String reason) implements JobStatus {}

    /**
     * Job has exhausted its max retry attempts and is quarantined in the Dead Letter Queue.
     *
     * @param reason Final failure reason
     */
    record DeadLettered(String reason) implements JobStatus {}
}
