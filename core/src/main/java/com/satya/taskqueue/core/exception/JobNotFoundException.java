package com.satya.taskqueue.core.exception;

import java.util.UUID;

/**
 * Thrown when a requested job cannot be found in the system.
 * Maps to HTTP 404 in the global exception handler.
 */
public class JobNotFoundException extends RuntimeException {

    public JobNotFoundException(UUID jobId) {
        super("Job not found: " + jobId);
    }

    public JobNotFoundException(String idempotencyKey) {
        super("Job not found for idempotency key: " + idempotencyKey);
    }
}
