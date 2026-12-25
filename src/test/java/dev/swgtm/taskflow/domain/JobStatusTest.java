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
        JobStatus running = new JobStatus.Running();
        JobStatus completed = new JobStatus.Completed(Instant.now());
        JobStatus failed = new JobStatus.Failed("Connection timeout");
        JobStatus deadLettered = new JobStatus.DeadLettered("Max retries exceeded");

        assertThat(describeStatus(pending)).isEqualTo("Pending in queue");
        assertThat(describeStatus(running)).isEqualTo("Running");
        assertThat(describeStatus(completed)).startsWith("Completed at");
        assertThat(describeStatus(failed)).isEqualTo("Failed: Connection timeout");
        assertThat(describeStatus(deadLettered)).isEqualTo("Dead-lettered: Max retries exceeded");
    }

    @Test
    @DisplayName("Job factory and transition methods preserve single source of truth for attemptCount")
    void testJobLifecycleTransitions() {
        Job pending = Job.newPending("SEND_EMAIL", "{\"to\":\"test@example.com\"}", "idemp-123", null);
        assertThat(pending.attemptCount()).isZero();
        assertThat(pending.status()).isInstanceOf(JobStatus.Pending.class);

        Job running1 = pending.markRunning();
        assertThat(running1.attemptCount()).isEqualTo(1);
        assertThat(running1.status()).isInstanceOf(JobStatus.Running.class);

        Job failed1 = running1.markFailed("SMTP timeout", Instant.now().plusSeconds(5));
        assertThat(failed1.attemptCount()).isEqualTo(1);
        assertThat(failed1.status()).isEqualTo(new JobStatus.Failed("SMTP timeout"));

        Job running2 = failed1.markRunning();
        assertThat(running2.attemptCount()).isEqualTo(2);

        Job completed = running2.markCompleted(Instant.now());
        assertThat(completed.attemptCount()).isEqualTo(2);
        assertThat(completed.status()).isInstanceOf(JobStatus.Completed.class);
    }

    private String describeStatus(JobStatus status) {
        // Notice: No default branch needed! The Java compiler verifies exhaustiveness.
        return switch (status) {
            case JobStatus.Pending ignored -> "Pending in queue";
            case JobStatus.Running ignored -> "Running";
            case JobStatus.Completed c -> "Completed at " + c.completedAt();
            case JobStatus.Failed f -> "Failed: " + f.reason();
            case JobStatus.DeadLettered d -> "Dead-lettered: " + d.reason();
        };
    }
}
