package dev.swgtm.taskflow.worker;

import dev.swgtm.taskflow.domain.Job;

/**
 * Contract for executing a specific job type.
 * <p>
 * Implementations must be <b>idempotent</b> because TaskFlow guarantees
 * at-least-once delivery across worker crashes and lease expirations.
 */
public interface JobHandler {

    /**
     * The unique job type string this handler processes (e.g. {@code "SEND_EMAIL"}).
     */
    String jobType();

    /**
     * Executes the job. Throwing any exception triggers retry backoff or DLQ quarantine.
     */
    void handle(Job job) throws Exception;
}
