package com.satya.taskqueue.worker.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Type-safe binding for {@code worker.*} configuration properties.
 *
 * <p>Spring relaxed binding maps {@code WORKER_RETRY_INITIAL_DELAY_MS}
 * env-var → {@code worker.retry.initial-delay-ms} → {@code retry.initialDelayMs}.
 *
 * <pre>
 * worker:
 *   retry:
 *     initial-delay-ms: 5000
 *     max-delay-ms: 300000
 *   consumer:
 *     stuck-job-threshold-minutes: 10
 *     stuck-job-max-batch: 50
 * </pre>
 */
@ConfigurationProperties(prefix = "worker")
public record WorkerProperties(
        RetrySettings retry,
        ConsumerSettings consumer
) {

    public record RetrySettings(
            /** Initial backoff delay in milliseconds (default 5 s). */
            long initialDelayMs,
            /** Maximum backoff delay in milliseconds (default 300 s = 5 min). */
            long maxDelayMs
    ) {
        public RetrySettings {
            if (initialDelayMs <= 0) initialDelayMs = 5_000L;
            if (maxDelayMs     <= 0) maxDelayMs     = 300_000L;
        }
    }

    public record ConsumerSettings(
            /** Minutes a job can stay IN_PROGRESS before RetryScheduler reclaims it. */
            int stuckJobThresholdMinutes,
            /** Max jobs the RetryScheduler safety-net processes per run. */
            int stuckJobMaxBatch
    ) {
        public ConsumerSettings {
            if (stuckJobThresholdMinutes <= 0) stuckJobThresholdMinutes = 10;
            if (stuckJobMaxBatch         <= 0) stuckJobMaxBatch         = 50;
        }
    }
}
