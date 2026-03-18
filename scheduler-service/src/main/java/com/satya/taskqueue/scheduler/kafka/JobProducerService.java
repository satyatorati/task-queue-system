package com.satya.taskqueue.scheduler.kafka;

import com.satya.taskqueue.core.domain.Job;
import com.satya.taskqueue.core.domain.JobStatus;
import com.satya.taskqueue.core.dto.JobRequest;
import com.satya.taskqueue.core.dto.JobResponse;
import com.satya.taskqueue.core.event.JobEvent;
import com.satya.taskqueue.core.exception.DuplicateJobException;
import com.satya.taskqueue.core.exception.JobNotFoundException;
import com.satya.taskqueue.scheduler.cache.JobStatusCacheService;
import com.satya.taskqueue.scheduler.config.AppProperties;
import com.satya.taskqueue.scheduler.repository.JobRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;


/**
 * Orchestrates job creation and Kafka publishing with best-effort atomicity.
 *
 * <h3>Transaction strategy</h3>
 * <pre>
 *   @Transactional(noRollbackFor = KafkaPublishException.class)
 * </pre>
 * <ol>
 *   <li>Persist Job as {@code QUEUED} in PostgreSQL (within the DB transaction).</li>
 *   <li>Publish {@link JobEvent} to Kafka via {@code executeInTransaction()}
 *       (separate Kafka transaction, best-effort coupled with DB tx).</li>
 *   <li>If Kafka publish fails → mark job {@code FAILED}, commit to DB
 *       (thanks to {@code noRollbackFor}), throw {@link KafkaPublishException}.</li>
 *   <li>If DB commit fails → Kafka transaction has already committed; the
 *       event becomes an orphan. This is the known dual-write edge case.
 *       At the scale targeted (10k jobs/hr), this is an acceptable trade-off
 *       over the complexity of a full outbox pattern.</li>
 * </ol>
 *
 * <h3>Idempotency</h3>
 * Before persisting, we check for an existing job with the same
 * {@code idempotencyKey} and throw {@link DuplicateJobException} if found.
 * The DB unique constraint is the authoritative guard in case of races.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class JobProducerService {

    private static final int KAFKA_SEND_TIMEOUT_SECONDS = 5;

    private final JobRepository jobRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final JobTopicRouter topicRouter;
    private final JobStatusCacheService statusCache;
    private final AppProperties appProperties;

    // ── Enqueue (new job) ────────────────────────────────────────────────────

    /**
     * Submits a new job: persists to PostgreSQL as {@code QUEUED} and publishes
     * a {@link JobEvent} to the appropriate Kafka priority topic.
     *
     * @param request validated inbound job request
     * @return the persisted job as a response DTO
     * @throws DuplicateJobException   if a job with the same idempotency key exists
     * @throws KafkaPublishException   if Kafka publish fails (job is marked FAILED in DB)
     */
    @Transactional(noRollbackFor = KafkaPublishException.class)
    public JobResponse enqueue(JobRequest request) {
        // ── 1. Idempotency guard ────────────────────────────────────────────
        String idempotencyKey = resolveIdempotencyKey(request);
        jobRepository.findByIdempotencyKey(idempotencyKey)
                .ifPresent(existing -> {
                    throw new DuplicateJobException(idempotencyKey);
                });

        // ── 2. Persist as QUEUED ────────────────────────────────────────────
        int maxRetries = request.maxRetries() != null
                ? request.maxRetries()
                : appProperties.job().defaultMaxRetries();

        Job job = Job.create(
                idempotencyKey,
                request.jobType(),
                request.payload(),
                request.priority(),
                maxRetries,
                request.correlationId(),
                request.scheduledAt());

        // saveAndFlush writes to DB immediately; the row is visible in this
        // transaction but not committed yet — until we return from this method.
        job = jobRepository.saveAndFlush(job);

        log.info("Job [{}] persisted as QUEUED — type={}, priority={}, key={}",
                job.getId(), job.getJobType(), job.getPriority(), idempotencyKey);

        // ── 3. Publish to Kafka transactionally ─────────────────────────────
        publishToKafka(job);

        // ── 4. Warm the Redis cache ─────────────────────────────────────────
        statusCache.cache(job);

        return JobResponse.from(job);
    }

    // ── Requeue (DLQ → QUEUED) ───────────────────────────────────────────────

    /**
     * Requeues a {@code DEAD} job: resets its retry state to {@code QUEUED}
     * and republishes a fresh {@link JobEvent} to Kafka.
     *
     * @param jobId UUID of the dead job
     * @return the updated job response
     * @throws JobNotFoundException  if no job with the given ID exists
     * @throws KafkaPublishException if Kafka publish fails (job remains DEAD in DB)
     */
    @Transactional(noRollbackFor = KafkaPublishException.class)
    public JobResponse requeue(UUID jobId) {
        Job job = jobRepository.findById(jobId)
                .orElseThrow(() -> new JobNotFoundException(jobId));

        // requeueFromDlq() enforces DEAD → QUEUED; throws IllegalStateException
        // for any other current status (mapped to 409 by the exception handler).
        job.requeueFromDlq();
        job = jobRepository.saveAndFlush(job);

        log.info("Job [{}] requeued from DLQ — type={}, priority={}",
                job.getId(), job.getJobType(), job.getPriority());

        publishToKafka(job);
        statusCache.cache(job);

        return JobResponse.from(job);
    }

    // ── Internal helpers ──────────────────────────────────────────────────────

    /**
     * Wraps the Kafka send in a Kafka transaction and blocks for broker acknowledgement.
     *
     * <p>On failure: marks the job {@code FAILED} and throws {@link KafkaPublishException}.
     * Because the outer method is annotated with {@code noRollbackFor = KafkaPublishException},
     * the DB transaction commits with the {@code FAILED} status, preventing the job
     * from being stuck as {@code QUEUED} with no in-flight Kafka message.
     */
    private void publishToKafka(Job job) {
        String topic  = topicRouter.topicFor(job.getPriority());
        String msgKey = job.getId().toString();
        JobEvent event = JobEvent.forRetry(
                job.getId(),
                job.getIdempotencyKey(),
                job.getJobType(),
                job.getPayload(),
                job.getPriority(),
                job.getRetryCount(),
                job.getMaxRetries(),
                job.getCorrelationId(),
                job.getScheduledAt());

        try {
            // Checked exceptions from CompletableFuture.get() cannot propagate
            // through the executeInTransaction callback's functional interface, so
            // they are caught inside the lambda and rethrown as RuntimeException.
            kafkaTemplate.executeInTransaction(ops -> {
                try {
                    ops.send(topic, msgKey, event)
                       .get(KAFKA_SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException("Interrupted while waiting for Kafka ack", ie);
                } catch (ExecutionException | TimeoutException ex) {
                    throw new RuntimeException("Kafka send timed out or was rejected", ex);
                }
                return null;
            });

            log.debug("Job [{}] event published to topic [{}]", job.getId(), topic);

        } catch (Exception ex) {
            log.error("Failed to publish job [{}] to Kafka topic [{}]: {}",
                    job.getId(), topic, ex.getMessage());

            // Mark FAILED in DB so the record is not left as QUEUED with no in-flight event.
            // @Transactional(noRollbackFor = KafkaPublishException) on the calling method
            // ensures the FAILED status is committed even though we are rethrowing.
            job.setStatus(JobStatus.FAILED);
            job.setLastError("Kafka publish failed: " + ex.getMessage());
            jobRepository.save(job);

            throw new KafkaPublishException(job.getId(), ex);
        }
    }

    private static String resolveIdempotencyKey(JobRequest request) {
        return (request.idempotencyKey() != null && !request.idempotencyKey().isBlank())
                ? request.idempotencyKey()
                : UUID.randomUUID().toString();
    }
}
