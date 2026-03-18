package com.satya.taskqueue.core.exception;

import com.satya.taskqueue.core.domain.JobStatus;

import java.util.UUID;

/**
 * Thrown when an operation is requested on a job that is not in a valid state for it.
 *
 * <p>For example: trying to requeue a job that is not {@link JobStatus#DEAD},
 * or retrying a job that is {@link JobStatus#COMPLETED}.
 *
 * <p>Maps to HTTP 409 Conflict in the global exception handler.
 */
public class InvalidJobStateException extends RuntimeException {

    private final UUID jobId;
    private final JobStatus currentStatus;

    public InvalidJobStateException(UUID jobId, JobStatus currentStatus, String operation) {
        super(String.format(
                "Cannot perform '%s' on job [%s]: current status is [%s]",
                operation, jobId, currentStatus));
        this.jobId         = jobId;
        this.currentStatus = currentStatus;
    }

    public UUID getJobId() {
        return jobId;
    }

    public JobStatus getCurrentStatus() {
        return currentStatus;
    }
}
