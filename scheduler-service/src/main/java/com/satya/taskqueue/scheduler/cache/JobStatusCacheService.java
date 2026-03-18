package com.satya.taskqueue.scheduler.cache;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.satya.taskqueue.core.domain.Job;
import com.satya.taskqueue.core.domain.JobStatus;
import com.satya.taskqueue.core.dto.JobResponse;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;

/**
 * Redis-backed cache for job status reads.
 *
 * <h3>Key schema</h3>
 * {@code job:status:{uuid}} → JSON serialisation of {@link JobResponse}
 *
 * <h3>TTL policy</h3>
 * <ul>
 *   <li>{@code COMPLETED}, {@code FAILED}, {@code DEAD} — 1-hour TTL.
 *       These are terminal (or semi-terminal) states that change infrequently;
 *       a short TTL limits stale data exposure.</li>
 *   <li>{@code QUEUED}, {@code IN_PROGRESS} — no TTL. The next state-transition
 *       write will overwrite the entry. Avoids the "status disappears from cache
 *       while the job is still running" problem.</li>
 * </ul>
 *
 * <h3>Resilience</h3>
 * Cache operations are best-effort: any {@code Exception} is logged and swallowed
 * so a Redis outage never causes a job submission or status read to fail.
 * The caller falls back to PostgreSQL on a cache miss.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class JobStatusCacheService {

    static final String KEY_PREFIX = "job:status:";
    static final Duration TERMINAL_TTL = Duration.ofHours(1);

    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;

    /**
     * Writes (or overwrites) the cached status for a job after a state transition.
     * Silently swallows errors so a Redis failure never blocks the main flow.
     */
    public void cache(Job job) {
        try {
            String key  = keyFor(job.getId());
            String json = objectMapper.writeValueAsString(JobResponse.from(job));
            Duration ttl = ttlFor(job.getStatus());

            if (ttl != null) {
                redisTemplate.opsForValue().set(key, json, ttl);
            } else {
                redisTemplate.opsForValue().set(key, json);
            }
        } catch (Exception ex) {
            log.warn("Redis cache write failed for job [{}]: {}", job.getId(), ex.getMessage());
        }
    }

    /**
     * Returns the cached {@link JobResponse} if present, otherwise {@link Optional#empty()}.
     * The caller is responsible for falling back to PostgreSQL on an empty result.
     */
    public Optional<JobResponse> get(UUID jobId) {
        try {
            String json = redisTemplate.opsForValue().get(keyFor(jobId));
            if (json == null) return Optional.empty();
            return Optional.of(objectMapper.readValue(json, JobResponse.class));
        } catch (JsonProcessingException ex) {
            // Corrupted entry — treat as a miss; the DB will provide the truth
            log.warn("Redis cache read failed for job [{}] — deserialization error: {}",
                    jobId, ex.getMessage());
            return Optional.empty();
        } catch (Exception ex) {
            log.warn("Redis cache read failed for job [{}]: {}", jobId, ex.getMessage());
            return Optional.empty();
        }
    }

    /** Removes the cache entry (e.g. after a state is invalidated or job is deleted). */
    public void evict(UUID jobId) {
        try {
            redisTemplate.delete(keyFor(jobId));
        } catch (Exception ex) {
            log.warn("Redis eviction failed for job [{}]: {}", jobId, ex.getMessage());
        }
    }

    // ── Helpers ──────────────────────────────────────────────────────────────

    private static String keyFor(UUID jobId) {
        return KEY_PREFIX + jobId;
    }

    /**
     * Returns the TTL for the given status, or {@code null} for no-expiry.
     * Terminal states get a hard 1-hour TTL; non-terminal states have no expiry
     * so they survive until the next state-transition write overwrites them.
     */
    private Duration ttlFor(JobStatus status) {
        return switch (status) {
            case COMPLETED, FAILED, DEAD -> TERMINAL_TTL;
            case QUEUED, IN_PROGRESS     -> null;
        };
    }
}
