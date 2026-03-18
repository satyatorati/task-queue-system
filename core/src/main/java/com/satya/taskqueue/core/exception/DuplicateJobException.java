package com.satya.taskqueue.core.exception;

/**
 * Thrown when a job submission carries an idempotency key that already exists.
 *
 * <p>The global exception handler maps this to HTTP 409 Conflict and returns
 * the existing job in the response body so the caller can treat it as idempotent.
 */
public class DuplicateJobException extends RuntimeException {

    private final String idempotencyKey;

    public DuplicateJobException(String idempotencyKey) {
        super("Job already exists with idempotency key: " + idempotencyKey);
        this.idempotencyKey = idempotencyKey;
    }

    public String getIdempotencyKey() {
        return idempotencyKey;
    }
}
