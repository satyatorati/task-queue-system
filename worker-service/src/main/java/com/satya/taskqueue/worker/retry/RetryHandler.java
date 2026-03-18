package com.satya.taskqueue.worker.retry;

import com.satya.taskqueue.core.domain.Job;
import com.satya.taskqueue.core.domain.JobStatus;
import com.satya.taskqueue.core.event.JobEvent;
import com.satya.taskqueue.core.exception.NonRetriableJobException;
import com.satya.taskqueue.worker.cache.JobStatusCacheService;
import com.satya.taskqueue.worker.config.WorkerProperties;
import com.satya.taskqueue.worker.kafka.JobTopicRouter;
import com.satya.taskqueue.worker.repository.JobRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;

/**
 * Handles post-execution job fate: retry with backoff, DLQ routing, or completion.
 *
 * <h3>Backoff formula</h3>
 * <pre>
 *   delay = min(initialDelayMs * 2^retryCount, maxDelayMs)
 * </pre>
 * Defaults: {@code initialDelayMs=5000} (5 s), {@code maxDelayMs=300000} (5 min).
 *
 * <h3>Routing decisions</h3>
 * <ul>
 *   <li><b>Success</b> → mark COMPLETED, update cache.</li>
 *   <li><b>Retriable failure, retries remaining</b> → {@code recordAttemptFailure},
 *       status=FAILED, set {@code nextRetryAt}, re-publish to same priority topic.</li>
 *   <li><b>Retriable failure, retries exhausted</b> → {@code recordAttemptFailure},
 *       status=DEAD, publish to DLQ.</li>
 *   <li><b>Non-retriable failure</b> → {@code markNonRetriable}, status=DEAD,
 *       publish to DLQ immediately.</li>
 * </ul>
 */
@Service
public class RetryHandler {

    private static final Logger log = LoggerFactory.getLogger(RetryHandler.class);

    private final JobRepository         jobRepository;
    private final JobStatusCacheService cache;
    private final KafkaTemplate<String, JobEvent> kafkaTemplate;
    private final JobTopicRouter        topicRouter;
    private final WorkerProperties      properties;

    public RetryHandler(
            JobRepository jobRepository,
            JobStatusCacheService cache,
            KafkaTemplate<String, JobEvent> kafkaTemplate,
            JobTopicRouter topicRouter,
            WorkerProperties properties) {
        this.jobRepository = jobRepository;
        this.cache         = cache;
        this.kafkaTemplate = kafkaTemplate;
        this.topicRouter   = topicRouter;
        this.properties    = properties;
    }

    // ── Success path ──────────────────────────────────────────────────────────

    @Transactional
    public void markSuccess(Job job) {
        job.markCompleted();
        jobRepository.save(job);
        cache.put(job);
        log.info("Job [{}] COMPLETED successfully", job.getId());
    }

    // ── Retriable failure path ─────────────────────────────────────────────────

    @Transactional
    public void handleRetriableFailure(Job job, String errorMessage) {
        long delayMs   = computeBackoffMs(job.getRetryCount());
        Instant retryAt = Instant.now().plusMillis(delayMs);

        job.recordAttemptFailure(errorMessage, retryAt);
        jobRepository.save(job);
        cache.put(job);

        if (job.getStatus() == JobStatus.DEAD) {
            // Retries exhausted — route to DLQ
            log.warn("Job [{}] retry budget exhausted (retryCount={}) → DLQ",
                    job.getId(), job.getRetryCount());
            publishToDlq(job);
        } else {
            // Still has budget — re-enqueue to same priority topic
            log.info("Job [{}] will retry in {} ms (attempt {}/{})",
                    job.getId(), delayMs, job.getRetryCount(), job.getMaxRetries());
            String topic = topicRouter.topicFor(job.getPriority());
            kafkaTemplate.send(topic, job.getId().toString(), jobEventFrom(job));
        }
    }

    // ── Non-retriable failure path ─────────────────────────────────────────────

    @Transactional
    public void handleNonRetriableFailure(Job job, NonRetriableJobException ex) {
        log.error("Job [{}] permanently failed (non-retriable): {}", job.getId(), ex.getMessage());
        job.markNonRetriable(ex.getMessage());
        jobRepository.save(job);
        cache.put(job);
        publishToDlq(job);
    }

    // ── DLQ publishing ────────────────────────────────────────────────────────

    private void publishToDlq(Job job) {
        try {
            kafkaTemplate.send(topicRouter.dlqTopic(),
                    job.getId().toString(),
                    jobEventFrom(job));
        } catch (Exception e) {
            // DLQ publish failure is logged but never re-thrown — the DB state
            // (DEAD) is the source of truth; the DLQ entry is best-effort.
            log.error("Failed to publish job [{}] to DLQ: {}", job.getId(), e.getMessage(), e);
        }
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    private JobEvent jobEventFrom(Job job) {
        return JobEvent.forRetry(
                job.getId(),
                job.getIdempotencyKey(),
                job.getJobType(),
                job.getPayload(),
                job.getPriority(),
                job.getRetryCount(),
                job.getMaxRetries(),
                job.getCorrelationId(),
                job.getScheduledAt());
    }

    // ── Backoff computation ───────────────────────────────────────────────────

    /**
     * Computes {@code min(initialDelayMs * 2^retryCount, maxDelayMs)}.
     * Uses bit-shift for efficiency; caps shift at 30 to prevent long overflow.
     */
    long computeBackoffMs(int retryCount) {
        long initial = properties.retry().initialDelayMs();
        long max     = properties.retry().maxDelayMs();
        int  shift   = Math.min(retryCount, 30);
        long delay   = initial * (1L << shift);
        return Math.min(delay, max);
    }
}
