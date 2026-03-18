package com.satya.taskqueue.core.dto;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.satya.taskqueue.core.domain.Job;
import com.satya.taskqueue.core.domain.JobPriority;
import com.satya.taskqueue.core.domain.JobStatus;

import java.time.Instant;
import java.util.UUID;

/**
 * Outbound representation of a {@link Job} returned by all REST endpoints.
 *
 * <p>{@code @JsonInclude(NON_NULL)} suppresses optional fields (e.g. {@code lastError},
 * {@code completedAt}) that are not set, keeping API responses lean.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record JobResponse(

        UUID id,
        String idempotencyKey,
        String jobType,

        /** Raw JSON string stored as the job's payload. */
        String payload,

        JobPriority priority,
        JobStatus status,

        int retryCount,
        int maxRetries,

        /** Present only when the last processing attempt failed. */
        String lastError,

        String correlationId,
        Instant scheduledAt,
        Instant createdAt,
        Instant updatedAt,

        /** Present only when status is {@link JobStatus#COMPLETED}. */
        Instant completedAt

) {
    /**
     * Converts a {@link Job} JPA entity to its REST response representation.
     * This is the single mapping point — keeps entities out of the HTTP layer.
     */
    public static JobResponse from(Job job) {
        return new JobResponse(
                job.getId(),
                job.getIdempotencyKey(),
                job.getJobType(),
                job.getPayload(),
                job.getPriority(),
                job.getStatus(),
                job.getRetryCount(),
                job.getMaxRetries(),
                job.getLastError(),
                job.getCorrelationId(),
                job.getScheduledAt(),
                job.getCreatedAt(),
                job.getUpdatedAt(),
                job.getCompletedAt()
        );
    }
}
