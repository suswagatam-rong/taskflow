package dev.swgtm.taskflow.worker;

import dev.swgtm.taskflow.domain.Job;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Sample handler for {@code SEND_EMAIL} jobs so the end-to-end pipeline
 * can be exercised locally.
 */
@Component
public class SendEmailJobHandler implements JobHandler {

    private static final Logger log = LoggerFactory.getLogger(SendEmailJobHandler.class);

    @Override
    public String jobType() {
        return "SEND_EMAIL";
    }

    @Override
    public void handle(Job job) throws InterruptedException {
        log.info("Sending email for jobId={} attempt={}/{} payload={}",
                job.id(), job.attemptCount(), job.maxAttempts(), job.payload());
        // Simulate I/O latency (virtual thread yields without blocking OS threads)
        Thread.sleep(1000);
        log.info("Email sent for jobId={}", job.id());
    }
}
