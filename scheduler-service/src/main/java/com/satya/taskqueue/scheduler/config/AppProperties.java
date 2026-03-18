package com.satya.taskqueue.scheduler.config;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotEmpty;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.util.List;

/**
 * Strongly-typed binding for the {@code app.*} section of {@code application.yml}.
 *
 * <p>Enabled via {@code @EnableConfigurationProperties(AppProperties.class)} in
 * {@link AppConfig}. Spring Boot's relaxed binding maps {@code app.api-keys} →
 * {@code apiKeys}, {@code app.job.default-max-retries} → {@code job.defaultMaxRetries}.
 *
 * <p>A comma-separated env var ({@code API_KEYS=key1,key2}) is automatically
 * converted to a {@code List<String>} by Spring Boot's property binding.
 */
@Validated
@ConfigurationProperties(prefix = "app")
public record AppProperties(

        /** One or more valid X-API-Key values. Supports key rotation. */
        @NotEmpty(message = "At least one API key must be configured (app.api-keys)")
        List<String> apiKeys,

        /** Job-submission behaviour defaults. */
        JobDefaults job,

        /** Redis cache configuration. */
        RedisSettings redis

) {
    public record JobDefaults(

            /** Max retry attempts applied when the caller omits {@code maxRetries}. */
            @Min(0) int defaultMaxRetries

    ) {}

    public record RedisSettings(

            /**
             * TTL in seconds for non-terminal job statuses.
             * Terminal statuses (COMPLETED, FAILED, DEAD) always use a hard-coded 1-hour TTL.
             */
            @Min(0) long statusTtlSeconds

    ) {}
}
