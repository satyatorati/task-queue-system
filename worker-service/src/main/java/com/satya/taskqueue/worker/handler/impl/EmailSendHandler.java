package com.satya.taskqueue.worker.handler.impl;

import com.satya.taskqueue.core.domain.Job;
import com.satya.taskqueue.worker.handler.JobHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Stub handler for {@code EMAIL_SEND} jobs.
 *
 * <p>In a real implementation this would call an SMTP relay or a transactional
 * email provider (e.g. SendGrid, SES). Here it simulates a 50 ms send latency
 * and logs key payload metadata for observability.
 */
@Component
public class EmailSendHandler implements JobHandler {

    private static final Logger log = LoggerFactory.getLogger(EmailSendHandler.class);

    @Override
    public String supportedType() {
        return "EMAIL_SEND";
    }

    @Override
    public void handle(Job job) {
        log.info("[EMAIL_SEND] Sending email — jobId={} correlationId={}",
                job.getId(), job.getCorrelationId());
        try {
            Thread.sleep(50);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        log.info("[EMAIL_SEND] Email sent successfully — jobId={}", job.getId());
    }
}
