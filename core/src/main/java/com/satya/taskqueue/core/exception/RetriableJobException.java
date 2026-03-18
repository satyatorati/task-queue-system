package com.satya.taskqueue.core.exception;

/**
 * Thrown by a {@link com.satya.taskqueue.worker.handler.JobHandler} when the
 * failure is transient and the job should be retried with exponential backoff.
 *
 * <p>Examples: network timeouts, temporary service unavailability, rate limiting.
 *
 * <p>The {@code RetryHandler} catches this and re-enqueues the job to the same
 * priority topic after computing the backoff delay. If {@code retryCount} has
 * reached {@code maxRetries}, the job is routed to the DLQ instead.
 */
public class RetriableJobException extends RuntimeException {

    public RetriableJobException(String message) {
        super(message);
    }

    public RetriableJobException(String message, Throwable cause) {
        super(message, cause);
    }
}
