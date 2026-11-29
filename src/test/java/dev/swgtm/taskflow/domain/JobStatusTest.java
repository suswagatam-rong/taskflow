package dev.swgtm.taskflow.domain;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

class JobStatusTest {

    @Test
    @DisplayName("Pattern matching over sealed JobStatus covers all variants cleanly")
    void testPatternMatchingOverSealedJobStatus() {
        JobStatus pending = new JobStatus.Pending();
        JobStatus running = new JobStatus.Running(1);
        JobStatus completed = new JobStatus.Completed(Instant.now());
        JobStatus failed = new JobStatus.Failed(2, "Connection timeout");
        JobStatus deadLettered = new JobStatus.DeadLettered("Max retries exceeded");

        assertThat(describeStatus(pending)).isEqualTo("Pending in queue");
        assertThat(describeStatus(running)).isEqualTo("Running attempt #1");
        assertThat(describeStatus(completed)).startsWith("Completed at");
        assertThat(describeStatus(failed)).isEqualTo("Failed attempt #2: Connection timeout");
        assertThat(describeStatus(deadLettered)).isEqualTo("Dead-lettered: Max retries exceeded");
    }

    @Test
    @DisplayName("Job factory method creates valid pending job")
    void testNewPendingJob() {
        Job job = Job.newPending("SEND_EMAIL", "{\"to\":\"test@example.com\"}", "idemp-123", null);

        assertThat(job.id()).isNotNull();
        assertThat(job.type()).isEqualTo("SEND_EMAIL");
        assertThat(job.status()).isInstanceOf(JobStatus.Pending.class);
        assertThat(job.attemptCount()).isZero();
        assertThat(job.maxAttempts()).isEqualTo(5);
        assertThat(job.runAt()).isNotNull();
    }

    private String describeStatus(JobStatus status) {
        // Notice: No default branch needed! The Java compiler verifies exhaustiveness.
        return switch (status) {
            case JobStatus.Pending ignored -> "Pending in queue";
            case JobStatus.Running r -> "Running attempt #" + r.attempt();
            case JobStatus.Completed c -> "Completed at " + c.completedAt();
            case JobStatus.Failed f -> "Failed attempt #" + f.attempt() + ": " + f.reason();
            case JobStatus.DeadLettered d -> "Dead-lettered: " + d.reason();
        };
    }
}
