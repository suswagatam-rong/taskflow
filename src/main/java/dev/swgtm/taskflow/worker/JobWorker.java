package dev.swgtm.taskflow.worker;

import dev.swgtm.taskflow.domain.Job;
import dev.swgtm.taskflow.persistence.JobEntity;
import dev.swgtm.taskflow.persistence.JobRepository;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * Crash-safe background worker pool running jobs on Java 21 virtual threads.
 * <p>
 * Execution flow per job:
 * <ol>
 *     <li><b>Tx 1 (claim):</b> Short transaction claims jobs with {@code SKIP LOCKED} and grants a lease.</li>
 *     <li><b>Execute (no DB tx):</b> Runs {@link JobHandler} on a virtual thread while a heartbeat renews the lease.</li>
 *     <li><b>Tx 2 (finish):</b> Short fenced UPDATE marks {@code COMPLETED}, retries with exponential backoff, or moves to {@code DEAD_LETTERED}.</li>
 * </ol>
 */
@Component
public class JobWorker {

    private static final Logger log = LoggerFactory.getLogger(JobWorker.class);

    private final JobRepository jobRepository;
    private final JobHandlerRegistry handlerRegistry;
    private final TransactionTemplate transactionTemplate;

    private final String workerId;
    private final int batchSize;
    private final Duration leaseDuration;
    private final Duration heartbeatInterval;
    private final long baseBackoffMs;
    private final long maxBackoffMs;

    private final ExecutorService workerExecutor = Executors.newVirtualThreadPerTaskExecutor();
    private final ScheduledExecutorService heartbeatExecutor = Executors.newSingleThreadScheduledExecutor(
            r -> Thread.ofPlatform().daemon(true).name("taskflow-heartbeat").unstarted(r)
    );

    public JobWorker(
            JobRepository jobRepository,
            JobHandlerRegistry handlerRegistry,
            TransactionTemplate transactionTemplate,
            @Value("${taskflow.worker.batch-size:10}") int batchSize,
            @Value("${taskflow.worker.lease-seconds:300}") long leaseSeconds,
            @Value("${taskflow.worker.base-backoff-ms:1000}") long baseBackoffMs,
            @Value("${taskflow.worker.max-backoff-ms:60000}") long maxBackoffMs
    ) {
        this.jobRepository = jobRepository;
        this.handlerRegistry = handlerRegistry;
        this.transactionTemplate = transactionTemplate;
        this.workerId = "worker-" + UUID.randomUUID().toString().substring(0, 8);
        this.batchSize = batchSize;
        this.leaseDuration = Duration.ofSeconds(leaseSeconds);
        this.heartbeatInterval = Duration.ofSeconds(Math.max(1, leaseSeconds / 3));
        this.baseBackoffMs = baseBackoffMs;
        this.maxBackoffMs = maxBackoffMs;
        log.info("Initialized JobWorker workerId={} batchSize={} leaseSeconds={} heartbeatSeconds={}",
                workerId, batchSize, leaseSeconds, heartbeatInterval.toSeconds());
    }

    @Scheduled(fixedDelayString = "${taskflow.worker.poll-interval-ms:1000}")
    public void pollAndDispatch() {
        List<Job> claimedJobs = transactionTemplate.execute(status ->
                jobRepository.claimPendingJobs(workerId, batchSize, leaseDuration.toSeconds()).stream()
                        .map(JobEntity::toDomain)
                        .toList()
        );

        if (claimedJobs == null || claimedJobs.isEmpty()) {
            return;
        }

        for (Job job : claimedJobs) {
            workerExecutor.submit(() -> executeWithLease(job));
        }
    }

    @Scheduled(fixedDelayString = "${taskflow.worker.reap-interval-ms:30000}")
    public void reapExpiredLeases() {
        Integer recovered = transactionTemplate.execute(status -> jobRepository.reapExpiredLeases());
        if (recovered != null && recovered > 0) {
            log.warn("Reaper recovered {} abandoned RUNNING job(s) with expired leases", recovered);
        }
    }

    private void executeWithLease(Job job) {
        ScheduledFuture<?> heartbeat = heartbeatExecutor.scheduleAtFixedRate(
                () -> renewLeaseSafely(job),
                heartbeatInterval.toMillis(),
                heartbeatInterval.toMillis(),
                TimeUnit.MILLISECONDS
        );

        try {
            JobHandler handler = handlerRegistry.findHandler(job.type())
                    .orElseThrow(() -> new IllegalStateException("No JobHandler registered for type: " + job.type()));

            handler.handle(job);
            markCompleted(job);
        } catch (Exception ex) {
            log.warn("Job failed jobId={} type={} attempt={}/{} error={}",
                    job.id(), job.type(), job.attemptCount(), job.maxAttempts(), ex.getMessage());
            markFailedOrDeadLetter(job, ex.getMessage());
        } finally {
            heartbeat.cancel(false);
        }
    }

    private void renewLeaseSafely(Job job) {
        try {
            Integer updated = transactionTemplate.execute(status ->
                    jobRepository.renewLease(job.id(), workerId, job.attemptCount(), leaseDuration.toSeconds())
            );
            if (updated == null || updated == 0) {
                log.warn("Heartbeat lost ownership of jobId={} attempt={} workerId={}",
                        job.id(), job.attemptCount(), workerId);
            }
        } catch (Exception ex) {
            log.error("Failed to renew lease for jobId={}", job.id(), ex);
        }
    }

    private void markCompleted(Job job) {
        Integer updated = transactionTemplate.execute(status ->
                jobRepository.markCompletedFenced(job.id(), workerId, job.attemptCount(), Instant.now())
        );
        if (updated == null || updated == 0) {
            log.warn("Fenced completion ignored (lease lost) for jobId={} attempt={} workerId={}",
                    job.id(), job.attemptCount(), workerId);
        }
    }

    private void markFailedOrDeadLetter(Job job, String rawReason) {
        String reason = rawReason != null ? rawReason : "Unknown error";
        boolean exhausted = job.attemptCount() >= job.maxAttempts();
        String nextStatus = exhausted ? "DEAD_LETTERED" : "PENDING";
        Instant nextRunAt = exhausted ? Instant.now() : Instant.now().plusMillis(calculateBackoffMs(job.attemptCount()));

        Integer updated = transactionTemplate.execute(status ->
                jobRepository.markFailedFenced(
                        job.id(),
                        workerId,
                        job.attemptCount(),
                        nextStatus,
                        reason,
                        nextRunAt
                )
        );
        if (updated == null || updated == 0) {
            log.warn("Fenced failure update ignored (lease lost) for jobId={} attempt={} workerId={}",
                    job.id(), job.attemptCount(), workerId);
        }
    }

    private long calculateBackoffMs(int attempt) {
        long exponential = (long) Math.min(baseBackoffMs * Math.pow(2, Math.max(0, attempt - 1)), maxBackoffMs);
        long jitter = ThreadLocalRandom.current().nextLong(0, Math.max(1, baseBackoffMs));
        return exponential + jitter;
    }

    @PreDestroy
    public void shutdown() {
        workerExecutor.shutdown();
        try {
            if (!workerExecutor.awaitTermination(30, TimeUnit.SECONDS)) {
                log.warn("Timed out waiting for in-flight jobs to finish; forcing shutdown");
                workerExecutor.shutdownNow();
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            workerExecutor.shutdownNow();
        } finally {
            heartbeatExecutor.shutdownNow();
        }
    }
}
