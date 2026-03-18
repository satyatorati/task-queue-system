package com.satya.taskqueue.worker.handler.impl;

import com.satya.taskqueue.core.domain.Job;
import com.satya.taskqueue.worker.handler.JobHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Stub handler for {@code REPORT_GENERATE} jobs.
 *
 * <p>Simulates a 200 ms report-generation workload (e.g. PDF rendering,
 * aggregation query, S3 upload). Always succeeds in this stub.
 */
@Component
public class ReportGenerateHandler implements JobHandler {

    private static final Logger log = LoggerFactory.getLogger(ReportGenerateHandler.class);

    @Override
    public String supportedType() {
        return "REPORT_GENERATE";
    }

    @Override
    public void handle(Job job) {
        log.info("[REPORT_GENERATE] Generating report — jobId={} correlationId={}",
                job.getId(), job.getCorrelationId());
        try {
            Thread.sleep(200);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        log.info("[REPORT_GENERATE] Report generated successfully — jobId={}", job.getId());
    }
}
