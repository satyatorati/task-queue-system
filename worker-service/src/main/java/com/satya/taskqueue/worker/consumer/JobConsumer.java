package com.satya.taskqueue.worker.consumer;

import com.satya.taskqueue.core.domain.Job;
import com.satya.taskqueue.core.event.JobEvent;
import com.satya.taskqueue.core.exception.NonRetriableJobException;
import com.satya.taskqueue.core.exception.RetriableJobException;
import com.satya.taskqueue.worker.repository.JobRepository;
import com.satya.taskqueue.worker.retry.RetryHandler;
import com.satya.taskqueue.worker.service.JobExecutorService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Kafka consumers for the three priority topics.
 *
 * <p>Each listener method uses its own
 * {@link org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory}
 * (via {@code containerFactory}) so thread-pool sizes can be tuned independently:
 * HIGH gets 6 threads (one per partition), MEDIUM gets 3, LOW gets 1.
 *
 * <h3>Processing flow per message</h3>
 * <ol>
 *   <li>Load the {@link Job} entity from PostgreSQL using the {@code jobId} in the event.
 *       The event payload is informational; the DB record is authoritative.</li>
 *   <li>Transition the job to {@code IN_PROGRESS} via {@link Job#markInProgress()}.</li>
 *   <li>Delegate execution to {@link JobExecutorService}.</li>
 *   <li>On success → {@link RetryHandler#markSuccess(Job)}.</li>
 *   <li>On {@link RetriableJobException} or unexpected exception → {@link RetryHandler#handleRetriableFailure}.</li>
 *   <li>On {@link NonRetriableJobException} → {@link RetryHandler#handleNonRetriableFailure}.</li>
 *   <li>ACK the Kafka offset only after the DB write succeeds (manual ACK mode).</li>
 * </ol>
 */
@Component
public class JobConsumer {

    private static final Logger log = LoggerFactory.getLogger(JobConsumer.class);

    private final JobRepository     jobRepository;
    private final JobExecutorService executorService;
    private final RetryHandler      retryHandler;

    public JobConsumer(
            JobRepository jobRepository,
            JobExecutorService executorService,
            RetryHandler retryHandler) {
        this.jobRepository   = jobRepository;
        this.executorService = executorService;
        this.retryHandler    = retryHandler;
    }

    // ── HIGH priority ─────────────────────────────────────────────────────────

    @KafkaListener(
            topics       = "${kafka.topics.high:task.high}",
            groupId      = "${spring.kafka.consumer.group-id}",
            containerFactory = "highFactory")
    public void consumeHigh(ConsumerRecord<String, JobEvent> record, Acknowledgment ack) {
        process(record, ack);
    }

    // ── MEDIUM priority ───────────────────────────────────────────────────────

    @KafkaListener(
            topics       = "${kafka.topics.medium:task.medium}",
            groupId      = "${spring.kafka.consumer.group-id}",
            containerFactory = "mediumFactory")
    public void consumeMedium(ConsumerRecord<String, JobEvent> record, Acknowledgment ack) {
        process(record, ack);
    }

    // ── LOW priority ──────────────────────────────────────────────────────────

    @KafkaListener(
            topics       = "${kafka.topics.low:task.low}",
            groupId      = "${spring.kafka.consumer.group-id}",
            containerFactory = "lowFactory")
    public void consumeLow(ConsumerRecord<String, JobEvent> record, Acknowledgment ack) {
        process(record, ack);
    }

    // ── Shared processing logic ───────────────────────────────────────────────

    private void process(ConsumerRecord<String, JobEvent> record, Acknowledgment ack) {
        JobEvent event = record.value();

        if (event == null) {
            log.warn("Received null JobEvent on topic [{}] partition [{}] offset [{}] — skipping",
                    record.topic(), record.partition(), record.offset());
            ack.acknowledge();
            return;
        }

        log.info("Consuming job [{}] type=[{}] priority=[{}] attempt={}/{}",
                event.jobId(), event.jobType(), event.priority(),
                event.retryCount() + 1, event.maxRetries());

        Job job = jobRepository.findById(event.jobId()).orElse(null);
        if (job == null) {
            log.error("Job [{}] not found in DB — orphan Kafka message, discarding", event.jobId());
            ack.acknowledge();
            return;
        }

        try {
            job.markInProgress();
            jobRepository.save(job);

            executorService.execute(job);

            retryHandler.markSuccess(job);

        } catch (NonRetriableJobException ex) {
            retryHandler.handleNonRetriableFailure(job, ex);

        } catch (Exception ex) {
            // Catches both RetriableJobException and any unexpected RuntimeException
            log.warn("Job [{}] failed (attempt {}/{}) — {}: {}",
                    job.getId(), job.getRetryCount() + 1, job.getMaxRetries(),
                    ex.getClass().getSimpleName(), ex.getMessage());
            retryHandler.handleRetriableFailure(job, ex.getMessage());
        }

        // ACK after DB write — if the JVM crashes before this line,
        // Kafka re-delivers and the job is re-claimed (idempotent via optimistic lock).
        ack.acknowledge();
    }
}
