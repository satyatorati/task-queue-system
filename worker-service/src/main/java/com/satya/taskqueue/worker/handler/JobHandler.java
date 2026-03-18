package com.satya.taskqueue.worker.handler;

import com.satya.taskqueue.core.domain.Job;
import com.satya.taskqueue.core.exception.NonRetriableJobException;
import com.satya.taskqueue.core.exception.RetriableJobException;

/**
 * Strategy interface for processing a specific job type.
 *
 * <p>Implementations are discovered by {@link com.satya.taskqueue.worker.service.JobExecutorService}
 * via a {@code Map<String, JobHandler>} keyed on {@link #supportedType()}.
 *
 * <p>Throwing contract:
 * <ul>
 *   <li>{@link RetriableJobException} — transient failure; job will be
 *       re-enqueued with exponential backoff.</li>
 *   <li>{@link NonRetriableJobException} — permanent failure; job is
 *       routed directly to the DLQ without retrying.</li>
 *   <li>Any other {@link RuntimeException} — treated as retriable by default.</li>
 * </ul>
 */
public interface JobHandler {

    /**
     * The job-type string this handler processes (e.g. {@code "EMAIL_SEND"}).
     * Must match the {@code jobType} field on {@link Job} exactly (case-sensitive).
     */
    String supportedType();

    /**
     * Executes the job.
     *
     * @param job the fully-loaded job entity (read-only; state transitions happen
     *            in {@code JobExecutorService} after this method returns)
     * @throws RetriableJobException    on transient failure
     * @throws NonRetriableJobException on permanent failure
     */
    void handle(Job job);
}
