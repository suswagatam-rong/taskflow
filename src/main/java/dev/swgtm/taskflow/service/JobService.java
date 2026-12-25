package dev.swgtm.taskflow.service;

import dev.swgtm.taskflow.api.dto.SubmitJobRequest;
import dev.swgtm.taskflow.domain.Job;
import dev.swgtm.taskflow.persistence.JobEntity;
import dev.swgtm.taskflow.persistence.JobRepository;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.databind.ObjectMapper;

import java.util.Optional;
import java.util.UUID;

/**
 * Application service handling job ingestion, idempotency, and status queries.
 */
@Service
public class JobService {

    private final JobRepository jobRepository;
    private final ObjectMapper objectMapper;

    public JobService(JobRepository jobRepository, ObjectMapper objectMapper) {
        this.jobRepository = jobRepository;
        this.objectMapper = objectMapper;
    }

    /**
     * Result of a job submission, indicating whether a new job was created
     * or an existing job was returned via idempotency.
     */
    public record SubmissionResult(Job job, boolean created) {}

    /**
     * Persists a new job or returns the existing job if {@code idempotencyKey} was already used.
     */
    @Transactional
    public SubmissionResult submitJob(SubmitJobRequest request) {
        validateRequest(request);

        String normalizedKey = normalizeKey(request.idempotencyKey());
        if (normalizedKey != null) {
            Optional<JobEntity> existing = jobRepository.findByIdempotencyKey(normalizedKey);
            if (existing.isPresent()) {
                return new SubmissionResult(existing.get().toDomain(), false);
            }
        }

        String payloadJson = objectMapper.writeValueAsString(request.payload());
        Job newJob = Job.newPending(
                request.type().trim(),
                payloadJson,
                normalizedKey,
                request.runAt()
        );

        try {
            JobEntity saved = jobRepository.saveAndFlush(JobEntity.fromDomain(newJob));
            return new SubmissionResult(saved.toDomain(), true);
        } catch (DataIntegrityViolationException ex) {
            // Handles the race condition where two concurrent requests arrive with the
            // same idempotencyKey simultaneously and pass the initial SELECT check.
            if (normalizedKey != null) {
                return jobRepository.findByIdempotencyKey(normalizedKey)
                        .map(entity -> new SubmissionResult(entity.toDomain(), false))
                        .orElseThrow(() -> ex);
            }
            throw ex;
        }
    }

    /**
     * Retrieves a job by its UUID.
     */
    @Transactional(readOnly = true)
    public Optional<Job> getJob(UUID id) {
        return jobRepository.findById(id).map(entity -> entity.toDomain());
    }

    private void validateRequest(SubmitJobRequest request) {
        if (request == null || request.type() == null || request.type().isBlank()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Job 'type' is required");
        }
        if (request.payload() == null) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Job 'payload' is required");
        }
    }

    private String normalizeKey(String key) {
        return (key == null || key.isBlank()) ? null : key.trim();
    }
}
