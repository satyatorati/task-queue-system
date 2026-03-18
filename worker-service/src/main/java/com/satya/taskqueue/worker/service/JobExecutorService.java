package com.satya.taskqueue.worker.service;

import com.satya.taskqueue.core.domain.Job;
import com.satya.taskqueue.core.exception.NonRetriableJobException;
import com.satya.taskqueue.core.exception.RetriableJobException;
import com.satya.taskqueue.worker.handler.JobHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Dispatches a job to the correct {@link JobHandler} by {@code jobType}.
 *
 * <p>All {@code @Component}-annotated {@link JobHandler} implementations are
 * auto-discovered by Spring and injected as a {@code List}. We build a
 * {@code Map<String, JobHandler>} keyed on {@link JobHandler#supportedType()}
 * for O(1) dispatch.
 *
 * <p>If no handler is registered for the job's type, a
 * {@link NonRetriableJobException} is thrown — routing the job directly to
 * the DLQ without consuming any retry budget.
 */
@Service
public class JobExecutorService {

    private static final Logger log = LoggerFactory.getLogger(JobExecutorService.class);

    private final Map<String, JobHandler> handlers;

    public JobExecutorService(List<JobHandler> handlerList) {
        this.handlers = handlerList.stream()
                .collect(Collectors.toMap(JobHandler::supportedType, Function.identity()));
        log.info("Registered job handlers: {}", handlers.keySet());
    }

    /**
     * Executes the job by dispatching to the registered handler.
     *
     * @throws NonRetriableJobException if no handler is registered for {@code job.getJobType()}
     * @throws RetriableJobException    propagated from the handler on transient failure
     * @throws RuntimeException         any other handler exception (treated as retriable upstream)
     */
    public void execute(Job job) {
        String jobType = job.getJobType();
        JobHandler handler = handlers.get(jobType);

        if (handler == null) {
            throw new NonRetriableJobException(
                    "No handler registered for jobType [" + jobType + "]");
        }

        log.debug("Dispatching job [{}] to handler [{}]", job.getId(), jobType);
        handler.handle(job);
    }
}
