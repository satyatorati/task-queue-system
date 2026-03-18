package com.satya.taskqueue.worker.consumer;

import com.satya.taskqueue.core.domain.JobStatus;
import com.satya.taskqueue.core.event.JobEvent;
import com.satya.taskqueue.worker.repository.JobRepository;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Consumes messages from the dead-letter queue ({@code task.dlq}).
 *
 * <p>Responsibilities:
 * <ol>
 *   <li>Log a structured {@code ERROR} entry with full job metadata so
 *       on-call engineers can triage failures from the log stream.</li>
 *   <li>Guard idempotently — if the job is already {@code DEAD} in the DB
 *       (the normal case), no further DB writes are made.</li>
 *   <li>If somehow a non-DEAD job lands in the DLQ (shouldn't happen, but
 *       defensive), mark it {@code DEAD} and save.</li>
 * </ol>
 *
 * <p>The DLQ is intentionally read-only from the worker's perspective. Manual
 * requeue is handled by the scheduler-service's {@code POST /{id}/requeue}
 * endpoint, which resets retry state and re-publishes to the priority topic.
 */
@Component
public class DlqConsumer {

    private static final Logger log = LoggerFactory.getLogger(DlqConsumer.class);

    private final JobRepository jobRepository;

    public DlqConsumer(JobRepository jobRepository) {
        this.jobRepository = jobRepository;
    }

    @KafkaListener(
            topics       = "${kafka.topics.dlq:task.dlq}",
            groupId      = "${spring.kafka.consumer.group-id}",
            containerFactory = "dlqFactory")
    public void consume(ConsumerRecord<String, JobEvent> record, Acknowledgment ack) {
        JobEvent event = record.value();

        if (event == null) {
            log.warn("Received null event on DLQ — discarding");
            ack.acknowledge();
            return;
        }

        log.error("DLQ message received — jobId={} jobType={} priority={} retryCount={} maxRetries={}",
                event.jobId(), event.jobType(), event.priority(),
                event.retryCount(), event.maxRetries());

        jobRepository.findById(event.jobId()).ifPresentOrElse(job -> {
            if (job.getStatus() == JobStatus.DEAD) {
                // Already in terminal state — nothing to do
                log.debug("Job [{}] is already DEAD in DB — DLQ entry acknowledged", job.getId());
            } else {
                // Defensive: ensure DB state matches DLQ routing
                log.warn("Job [{}] in DB status [{}] but received in DLQ — forcing to DEAD",
                        job.getId(), job.getStatus());
                job.markNonRetriable("Forced DEAD via DLQ consumer — unexpected state");
                jobRepository.save(job);
            }
        }, () -> log.error("DLQ message references unknown jobId [{}] — orphan event", event.jobId()));

        ack.acknowledge();
    }
}
