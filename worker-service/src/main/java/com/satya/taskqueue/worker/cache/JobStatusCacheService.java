package com.satya.taskqueue.worker.cache;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.satya.taskqueue.core.domain.Job;
import com.satya.taskqueue.core.domain.JobStatus;
import com.satya.taskqueue.core.dto.JobResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.UUID;

/**
 * Worker-service Redis cache writer.
 *
 * <p>After each state transition (IN_PROGRESS, COMPLETED, FAILED, DEAD) the
 * worker updates the cache so the scheduler-service's GET endpoint always
 * returns fresh status without a DB round-trip.
 *
 * <p>TTL policy (mirrors scheduler-service):
 * <ul>
 *   <li>Terminal states (COMPLETED, FAILED, DEAD) → 1 hour TTL</li>
 *   <li>Non-terminal (QUEUED, IN_PROGRESS) → no TTL (evicted on next update)</li>
 * </ul>
 *
 * <p>All Redis operations are wrapped in try-catch — a Redis outage must never
 * block job processing.
 */
@Service
public class JobStatusCacheService {

    private static final Logger log = LoggerFactory.getLogger(JobStatusCacheService.class);
    private static final String KEY_PREFIX   = "job:status:";
    private static final Duration TERMINAL_TTL = Duration.ofHours(1);

    private final StringRedisTemplate redis;
    private final ObjectMapper        objectMapper;

    public JobStatusCacheService(StringRedisTemplate redis, ObjectMapper objectMapper) {
        this.redis        = redis;
        this.objectMapper = objectMapper;
    }

    /**
     * Writes (or overwrites) the cached {@link JobResponse} for the given job.
     * Called after every successful state transition.
     */
    public void put(Job job) {
        try {
            String key   = KEY_PREFIX + job.getId();
            String value = objectMapper.writeValueAsString(JobResponse.from(job));
            if (isTerminal(job.getStatus())) {
                redis.opsForValue().set(key, value, TERMINAL_TTL);
            } else {
                redis.opsForValue().set(key, value);
            }
        } catch (Exception e) {
            log.warn("Redis cache write failed for job [{}] — continuing without cache: {}",
                    job.getId(), e.getMessage());
        }
    }

    /**
     * Removes the cached entry for the given job ID.
     * Called when a job is re-enqueued (transitions back to QUEUED).
     */
    public void evict(UUID jobId) {
        try {
            redis.delete(KEY_PREFIX + jobId);
        } catch (Exception e) {
            log.warn("Redis cache evict failed for job [{}]: {}", jobId, e.getMessage());
        }
    }

    private boolean isTerminal(JobStatus status) {
        return status == JobStatus.COMPLETED
                || status == JobStatus.FAILED
                || status == JobStatus.DEAD;
    }
}
