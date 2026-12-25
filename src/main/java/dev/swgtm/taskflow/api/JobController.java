package dev.swgtm.taskflow.api;

import dev.swgtm.taskflow.api.dto.JobResponse;
import dev.swgtm.taskflow.api.dto.SubmitJobRequest;
import dev.swgtm.taskflow.service.JobService;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.util.UUID;

/**
 * REST API controller for submitting and querying asynchronous jobs.
 */
@RestController
@RequestMapping("/api/jobs")
public class JobController {

    private final JobService jobService;

    public JobController(JobService jobService) {
        this.jobService = jobService;
    }

    /**
     * Submits a new job. Returns 201 Created for new jobs, or 200 OK if an
     * existing job is returned via idempotency key.
     */
    @PostMapping
    public ResponseEntity<JobResponse> submitJob(@RequestBody SubmitJobRequest request) {
        JobService.SubmissionResult result = jobService.submitJob(request);
        HttpStatus status = result.created() ? HttpStatus.CREATED : HttpStatus.OK;
        return ResponseEntity.status(status).body(JobResponse.fromDomain(result.job()));
    }

    /**
     * Retrieves a job's current state by ID.
     */
    @GetMapping("/{id}")
    public ResponseEntity<JobResponse> getJob(@PathVariable UUID id) {
        return jobService.getJob(id)
                .map(job -> ResponseEntity.ok(JobResponse.fromDomain(job)))
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Job not found: " + id));
    }
}
