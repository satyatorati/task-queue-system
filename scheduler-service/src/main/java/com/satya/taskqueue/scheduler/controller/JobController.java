package com.satya.taskqueue.scheduler.controller;

import com.satya.taskqueue.core.domain.JobStatus;
import com.satya.taskqueue.core.dto.JobRequest;
import com.satya.taskqueue.core.dto.JobResponse;
import com.satya.taskqueue.scheduler.kafka.JobProducerService;
import com.satya.taskqueue.scheduler.service.JobService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.web.PageableDefault;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.UUID;

/**
 * REST API for the task queue scheduler. All endpoints are protected by the
 * X-API-Key filter registered in
 * {@link com.satya.taskqueue.scheduler.config.AppConfig}.
 *
 * <h3>Status codes</h3>
 * <ul>
 *   <li>202 Accepted  — job submitted (not done, just enqueued)</li>
 *   <li>200 OK        — successful read or management operation</li>
 *   <li>400 Bad Request — validation failure (RFC 7807 body)</li>
 *   <li>401 Unauthorized — missing/invalid X-API-Key header</li>
 *   <li>404 Not Found — job does not exist</li>
 *   <li>409 Conflict  — duplicate key or illegal state transition</li>
 *   <li>503 Service Unavailable — Kafka publish failed</li>
 * </ul>
 */
@RestController
@RequestMapping("/api/v1/jobs")
@RequiredArgsConstructor
public class JobController {

    private final JobProducerService producerService;
    private final JobService jobService;

    // ── Submit ────────────────────────────────────────────────────────────────

    /**
     * Submit a new job for async processing.
     *
     * <p>Returns 202 Accepted (not 201 Created) because the job is queued for
     * processing, not yet completed. The response body contains the full job
     * record including its UUID, which the caller uses to poll for status.
     *
     * <p>If an idempotency key is supplied and a job with that key already exists,
     * the server returns 409 Conflict. The caller can treat this as idempotent
     * by catching 409 and fetching the existing job via GET.
     */
    @PostMapping
    public ResponseEntity<JobResponse> submit(@Valid @RequestBody JobRequest request) {
        JobResponse response = producerService.enqueue(request);
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(response);
    }

    // ── Read ──────────────────────────────────────────────────────────────────

    /**
     * Get a single job by its UUID.
     * Checks the Redis status cache first; falls back to PostgreSQL on a miss.
     */
    @GetMapping("/{id}")
    public JobResponse getById(@PathVariable UUID id) {
        return jobService.findById(id);
    }

    /**
     * Paginated job list with optional filters.
     *
     * @param status  optional — filter by job status (e.g. {@code ?status=FAILED})
     * @param jobType optional — filter by job type (e.g. {@code ?type=EMAIL_SEND})
     * @param pageable page/size/sort — defaults to page=0, size=20
     */
    @GetMapping
    public Page<JobResponse> list(
            @RequestParam(required = false) JobStatus status,
            @RequestParam(name = "type", required = false) String jobType,
            @PageableDefault(size = 20) Pageable pageable) {
        return jobService.list(status, jobType, pageable);
    }

    /**
     * List all dead-letter (DEAD status) jobs, ordered by creation time desc.
     * Useful for DLQ inspection and deciding which jobs to replay.
     *
     * <p>Note: this endpoint uses the literal path {@code /dlq}, which Spring MVC
     * matches before the {@code /{id}} path-variable pattern.
     */
    @GetMapping("/dlq")
    public Page<JobResponse> listDlq(@PageableDefault(size = 20) Pageable pageable) {
        return jobService.listDead(pageable);
    }

    // ── Management ────────────────────────────────────────────────────────────

    /**
     * Cancel a QUEUED job before it is picked up by a worker.
     *
     * <p>Transitions: {@code QUEUED → DEAD}. Returns 409 if the job is already
     * {@code IN_PROGRESS} or in a terminal state.
     */
    @PostMapping("/{id}/cancel")
    public JobResponse cancel(@PathVariable UUID id) {
        return jobService.cancel(id);
    }

    /**
     * Requeue a DEAD job from the DLQ for a fresh processing attempt.
     *
     * <p>Resets {@code retryCount} to 0, sets status back to {@code QUEUED},
     * and publishes a new {@link com.satya.taskqueue.core.event.JobEvent} to
     * the appropriate priority topic.
     *
     * <p>Returns 202 Accepted (job is re-enqueued, not yet processed).
     * Returns 409 if the job is not in {@code DEAD} status.
     */
    @PostMapping("/{id}/requeue")
    public ResponseEntity<JobResponse> requeue(@PathVariable UUID id) {
        JobResponse response = producerService.requeue(id);
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(response);
    }
}
