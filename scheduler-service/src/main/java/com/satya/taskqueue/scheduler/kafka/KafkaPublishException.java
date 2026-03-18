package com.satya.taskqueue.scheduler.kafka;

import java.util.UUID;

/**
 * Thrown when a {@link com.satya.taskqueue.core.event.JobEvent} cannot be
 * published to Kafka after the job has already been persisted to PostgreSQL.
 *
 * <p>This exception is declared in {@code @Transactional(noRollbackFor = ...)}
 * on {@link JobProducerService#enqueue} and {@link JobProducerService#requeue}
 * so that the DB transaction still commits — with the job in {@code FAILED} status —
 * rather than rolling back and losing the record entirely.
 *
 * <p>Maps to HTTP 503 Service Unavailable in the global exception handler.
 */
public class KafkaPublishException extends RuntimeException {

    private final UUID jobId;

    public KafkaPublishException(UUID jobId, Throwable cause) {
        super(String.format("Failed to publish job [%s] to Kafka: %s",
                jobId, cause.getMessage()), cause);
        this.jobId = jobId;
    }

    public UUID getJobId() {
        return jobId;
    }
}
