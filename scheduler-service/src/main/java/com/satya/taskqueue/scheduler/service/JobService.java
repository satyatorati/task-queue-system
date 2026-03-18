package com.satya.taskqueue.scheduler.service;

import com.satya.taskqueue.core.domain.Job;
import com.satya.taskqueue.core.domain.JobStatus;
import com.satya.taskqueue.core.dto.JobResponse;
import com.satya.taskqueue.core.exception.JobNotFoundException;
import com.satya.taskqueue.scheduler.cache.JobStatusCacheService;
import com.satya.taskqueue.scheduler.repository.JobRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

/**
 * Read and management operations on jobs that do not involve Kafka publishing.
 * Kafka-producing operations (enqueue, requeue) live in
 * {@link com.satya.taskqueue.scheduler.kafka.JobProducerService}.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class JobService {

    private final JobRepository jobRepository;
    private final JobStatusCacheService statusCache;

    // ── Reads ─────────────────────────────────────────────────────────────────

    /**
     * Returns the job by ID. Checks Redis first; falls back to PostgreSQL on a miss.
     * This is the hot path for the GET /api/v1/jobs/{id} endpoint.
     *
     * @throws JobNotFoundException if no job with the given ID exists in either store
     */
    @Transactional(readOnly = true)
    public JobResponse findById(UUID id) {
        return statusCache.get(id)
                .orElseGet(() -> {
                    Job job = jobRepository.findById(id)
                            .orElseThrow(() -> new JobNotFoundException(id));
                    // Opportunistically back-fill the cache on a miss
                    statusCache.cache(job);
                    return JobResponse.from(job);
                });
    }

    /**
     * Paginated job list with optional filters.
     *
     * @param status  filter by status — pass {@code null} to include all statuses
     * @param jobType filter by job type — pass {@code null} to include all types
     */
    @Transactional(readOnly = true)
    public Page<JobResponse> list(JobStatus status, String jobType, Pageable pageable) {
        return jobRepository
                .findByFilters(status, jobType, pageable)
                .map(JobResponse::from);
    }

    /**
     * Returns only {@link JobStatus#DEAD} jobs, ordered by creation time (oldest first).
     * Used by the DLQ inspection endpoint.
     */
    @Transactional(readOnly = true)
    public Page<JobResponse> listDead(Pageable pageable) {
        return jobRepository
                .findByStatusOrderByCreatedAtDesc(JobStatus.DEAD, pageable)
                .map(JobResponse::from);
    }

    // ── Mutations ─────────────────────────────────────────────────────────────

    /**
     * Cancels a {@code QUEUED} job.
     *
     * <p>{@link Job#cancel()} enforces the QUEUED → DEAD transition and throws
     * {@link IllegalStateException} for any other current status, which the
     * global exception handler maps to HTTP 409.
     *
     * @throws JobNotFoundException if the job does not exist
     */
    @Transactional
    public JobResponse cancel(UUID id) {
        Job job = jobRepository.findById(id)
                .orElseThrow(() -> new JobNotFoundException(id));

        job.cancel();                     // domain guard: only QUEUED → DEAD allowed
        jobRepository.save(job);
        statusCache.cache(job);

        log.info("Job [{}] cancelled", id);
        return JobResponse.from(job);
    }
}
