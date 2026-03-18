package com.satya.taskqueue.worker.handler.impl;

import com.satya.taskqueue.core.domain.Job;
import com.satya.taskqueue.core.exception.RetriableJobException;
import com.satya.taskqueue.worker.handler.JobHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.random.RandomGenerator;

/**
 * Stub handler for {@code DATA_SYNC} jobs.
 *
 * <p>Simulates a 100 ms data-sync workload with a 20 % chance of a transient
 * downstream failure. The random failure exercises the retry/backoff path
 * in integration tests without needing to mock a real external system.
 */
@Component
public class DataSyncHandler implements JobHandler {

    private static final Logger log = LoggerFactory.getLogger(DataSyncHandler.class);
    private static final double FAILURE_RATE = 0.20;

    private final RandomGenerator rng = RandomGenerator.getDefault();

    @Override
    public String supportedType() {
        return "DATA_SYNC";
    }

    @Override
    public void handle(Job job) {
        log.info("[DATA_SYNC] Starting sync — jobId={} correlationId={}",
                job.getId(), job.getCorrelationId());
        try {
            Thread.sleep(100);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        if (rng.nextDouble() < FAILURE_RATE) {
            log.warn("[DATA_SYNC] Transient downstream error — jobId={}", job.getId());
            throw new RetriableJobException(
                    "Downstream service temporarily unavailable — will retry with backoff");
        }

        log.info("[DATA_SYNC] Sync completed — jobId={}", job.getId());
    }
}
