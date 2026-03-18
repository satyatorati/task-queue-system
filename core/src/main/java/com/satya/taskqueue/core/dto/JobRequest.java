package com.satya.taskqueue.core.dto;

import com.satya.taskqueue.core.domain.JobPriority;
import jakarta.validation.constraints.*;

import java.time.Instant;

/**
 * Inbound payload for the {@code POST /api/v1/jobs} endpoint.
 *
 * <p>All validation annotations are enforced by Spring's {@code @Valid}
 * at the controller layer before any service logic runs.
 */
public record JobRequest(

        /**
         * Type identifier for the job handler (e.g. "EMAIL_SEND", "REPORT_GENERATE").
         * Must be non-blank and at most 100 characters.
         */
        @NotBlank(message = "jobType must not be blank")
        @Size(max = 100, message = "jobType must be at most 100 characters")
        String jobType,

        /**
         * Free-form JSON string carrying job-specific input data.
         * Stored as {@code jsonb} in PostgreSQL — must be valid JSON.
         * Example: {@code {"to":"user@example.com","subject":"Welcome"}}
         */
        @NotBlank(message = "payload must not be blank")
        String payload,

        /**
         * Routing priority. Defaults to {@link JobPriority#MEDIUM} if {@code null}.
         * HIGH → task.high topic (6 consumers)
         * MEDIUM → task.medium topic (3 consumers)
         * LOW → task.low topic (1 consumer)
         */
        JobPriority priority,

        /**
         * Maximum processing attempts before the job is routed to the DLQ.
         * If {@code null}, the system default (configured via {@code app.job.default-max-retries})
         * is applied. Must be between 0 and 10.
         */
        @Min(value = 0, message = "maxRetries must be >= 0")
        @Max(value = 10, message = "maxRetries must be <= 10")
        Integer maxRetries,

        /**
         * Caller-supplied deduplication key.
         * If a job with this key already exists, the existing job is returned
         * rather than creating a duplicate. If omitted, a UUID is auto-generated.
         */
        @Size(max = 255, message = "idempotencyKey must be at most 255 characters")
        String idempotencyKey,

        /**
         * Optional correlation ID for distributed tracing (e.g. a request trace ID).
         * Passed through to Kafka headers and stored for later lookup.
         */
        @Size(max = 255, message = "correlationId must be at most 255 characters")
        String correlationId,

        /**
         * Earliest time at which this job may be processed.
         * {@code null} means "process as soon as a worker is available".
         * Must be in the future; validated at the service layer.
         */
        Instant scheduledAt

) {}
