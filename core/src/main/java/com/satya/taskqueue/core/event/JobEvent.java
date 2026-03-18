package com.satya.taskqueue.core.event;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.satya.taskqueue.core.domain.JobPriority;

import java.time.Instant;
import java.util.UUID;

/**
 * Kafka message published to a priority topic when a job is enqueued or re-queued.
 *
 * <h3>Design notes</h3>
 * <ul>
 *   <li>Workers use {@code jobId} to load the canonical {@link com.satya.taskqueue.core.domain.Job}
 *       record from PostgreSQL — the event itself is a lightweight pointer, not the full entity.</li>
 *   <li>{@code payload} is included in the event so workers can process simple jobs without
 *       an extra DB round-trip, but the DB record is the source of truth.</li>
 *   <li>{@code retryCount} tells the worker whether this is a fresh attempt or a retry,
 *       so it can compute the correct backoff delay before executing.</li>
 *   <li>{@code @JsonIgnoreProperties(ignoreUnknown = true)} ensures forward-compatible
 *       deserialization when new fields are added in future schema versions.</li>
 * </ul>
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record JobEvent(

        /** UUID of the {@link com.satya.taskqueue.core.domain.Job} in PostgreSQL. */
        UUID jobId,

        /** Idempotency key — workers use this for deduplication guards. */
        String idempotencyKey,

        /** Job type string (e.g. "EMAIL_SEND") — used to select the handler. */
        String jobType,

        /** Raw JSON payload string forwarded to the job handler. */
        String payload,

        /** Priority that determined which topic this event was published to. */
        JobPriority priority,

        /**
         * Number of previous failed attempts for this job at the time of enqueue.
         * Workers use this to compute exponential backoff:
         * {@code delay = min(baseDelay * multiplier^retryCount, maxDelay)}
         */
        int retryCount,

        /** Upper bound on retry attempts — copied from the Job entity. */
        int maxRetries,

        /** Optional correlation ID for distributed tracing. */
        String correlationId,

        /** Earliest time at which the worker should execute this job. May be null. */
        Instant scheduledAt,

        /** Timestamp when this event was written to Kafka. */
        Instant enqueuedAt

) {
    /**
     * Convenience factory for the initial enqueue of a new job (retryCount = 0).
     */
    public static JobEvent of(
            UUID jobId,
            String idempotencyKey,
            String jobType,
            String payload,
            JobPriority priority,
            int maxRetries,
            String correlationId,
            Instant scheduledAt) {

        return new JobEvent(
                jobId,
                idempotencyKey,
                jobType,
                payload,
                priority,
                0,
                maxRetries,
                correlationId,
                scheduledAt,
                Instant.now()
        );
    }

    /**
     * Factory for retry events — preserves the current retry count from the DB.
     */
    public static JobEvent forRetry(
            UUID jobId,
            String idempotencyKey,
            String jobType,
            String payload,
            JobPriority priority,
            int currentRetryCount,
            int maxRetries,
            String correlationId,
            Instant scheduledAt) {

        return new JobEvent(
                jobId,
                idempotencyKey,
                jobType,
                payload,
                priority,
                currentRetryCount,
                maxRetries,
                correlationId,
                scheduledAt,
                Instant.now()
        );
    }
}
