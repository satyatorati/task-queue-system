package com.satya.taskqueue.core.exception;

/**
 * Thrown by a {@link com.satya.taskqueue.worker.handler.JobHandler} when the
 * failure is permanent and the job must be routed directly to the DLQ
 * without consuming any retry budget.
 *
 * <p>Examples: unknown jobType, schema validation failure, missing required
 * payload field, business-rule violation that will never succeed on retry.
 *
 * <p>The {@code RetryHandler} catches this, calls
 * {@link com.satya.taskqueue.core.domain.Job#markNonRetriable(String)} on the
 * job entity (status → DEAD, failureReason set), saves it, and publishes the
 * event to the DLQ topic — skipping any backoff delay.
 */
public class NonRetriableJobException extends RuntimeException {

    public NonRetriableJobException(String message) {
        super(message);
    }

    public NonRetriableJobException(String message, Throwable cause) {
        super(message, cause);
    }
}
