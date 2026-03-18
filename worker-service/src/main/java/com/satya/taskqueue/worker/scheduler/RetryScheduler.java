package com.satya.taskqueue.worker.scheduler;

import com.satya.taskqueue.core.domain.Job;
import com.satya.taskqueue.core.domain.JobStatus;
import com.satya.taskqueue.core.event.JobEvent;
import com.satya.taskqueue.worker.config.WorkerProperties;
import com.satya.taskqueue.worker.kafka.JobTopicRouter;
import com.satya.taskqueue.worker.repository.JobRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.domain.PageRequest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;

/**
 * Safety-net scheduler that periodically reclaims stuck or overdue jobs.
 *
 * <p>Two sweeps run every 60 seconds:
 *
 * <ol>
 *   <li><b>Stuck jobs</b> — jobs that have been {@code IN_PROGRESS} longer than
 *       {@code worker.consumer.stuck-job-threshold-minutes} (default 10 min).
 *       These indicate a worker crash mid-execution. They are reset to {@code FAILED}
 *       and re-published to their priority topic for retry.</li>
 *   <li><b>Overdue retries</b> — jobs in {@code FAILED} state whose
 *       {@code nextRetryAt} has passed. These were scheduled for retry but the
 *       re-enqueue Kafka publish may have failed. They are re-published now.</li>
 * </ol>
 *
 * <p>Both sweeps are bounded by {@code worker.consumer.stuck-job-max-batch}
 * (default 50) to avoid overwhelming the broker on restart after an outage.
 */
@Component
public class RetryScheduler {

    private static final Logger log = LoggerFactory.getLogger(RetryScheduler.class);

    private final JobRepository                   jobRepository;
    private final KafkaTemplate<String, JobEvent> kafkaTemplate;
    private final JobTopicRouter                  topicRouter;
    private final WorkerProperties                properties;

    public RetryScheduler(
            JobRepository jobRepository,
            KafkaTemplate<String, JobEvent> kafkaTemplate,
            JobTopicRouter topicRouter,
            WorkerProperties properties) {
        this.jobRepository = jobRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.topicRouter   = topicRouter;
        this.properties    = properties;
    }

    // ── Stuck-job sweep ───────────────────────────────────────────────────────

    @Scheduled(fixedDelayString = "${worker.scheduler.stuck-job-interval-ms:60000}")
    @Transactional
    public void recoverStuckJobs() {
        int thresholdMinutes = properties.consumer().stuckJobThresholdMinutes();
        int maxBatch         = properties.consumer().stuckJobMaxBatch();

        Instant cutoff = Instant.now().minusSeconds(thresholdMinutes * 60L);
        List<Job> stuck = jobRepository.findStuckJobs(cutoff, PageRequest.of(0, maxBatch));

        if (stuck.isEmpty()) return;

        log.warn("RetryScheduler found {} stuck IN_PROGRESS job(s) — reclaiming", stuck.size());

        for (Job job : stuck) {
            try {
                job.recordAttemptFailure("Reclaimed by RetryScheduler — worker crash suspected",
                        Instant.now());
                jobRepository.save(job);

                if (job.getStatus() == JobStatus.FAILED) {
                    String topic = topicRouter.topicFor(job.getPriority());
                    kafkaTemplate.send(topic, job.getId().toString(), eventFrom(job));
                    log.info("Stuck job [{}] re-enqueued to [{}]", job.getId(), topic);
                } else {
                    // retries exhausted → already DEAD, DLQ publish handled by RetryHandler
                    log.warn("Stuck job [{}] exhausted retries — marked DEAD", job.getId());
                    kafkaTemplate.send(topicRouter.dlqTopic(),
                            job.getId().toString(), eventFrom(job));
                }
            } catch (Exception e) {
                log.error("Failed to recover stuck job [{}]: {}", job.getId(), e.getMessage(), e);
            }
        }
    }

    // ── Overdue-retry sweep ───────────────────────────────────────────────────

    @Scheduled(fixedDelayString = "${worker.scheduler.overdue-retry-interval-ms:60000}")
    @Transactional
    public void requeueOverdueRetries() {
        int maxBatch = properties.consumer().stuckJobMaxBatch();

        List<Job> overdue = jobRepository.findJobsDueForRetry(
                JobStatus.FAILED, Instant.now(), PageRequest.of(0, maxBatch));

        if (overdue.isEmpty()) return;

        log.info("RetryScheduler found {} overdue FAILED job(s) — re-enqueuing", overdue.size());

        for (Job job : overdue) {
            try {
                String topic = topicRouter.topicFor(job.getPriority());
                kafkaTemplate.send(topic, job.getId().toString(), eventFrom(job));
                log.info("Overdue job [{}] re-enqueued to [{}]", job.getId(), topic);
            } catch (Exception e) {
                log.error("Failed to re-enqueue overdue job [{}]: {}", job.getId(), e.getMessage(), e);
            }
        }
    }

    // ── Helper ────────────────────────────────────────────────────────────────

    private JobEvent eventFrom(Job job) {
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
}
