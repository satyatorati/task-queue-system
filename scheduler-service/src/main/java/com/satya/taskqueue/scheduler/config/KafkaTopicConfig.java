package com.satya.taskqueue.scheduler.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

import java.time.Duration;

/**
 * Declares the four Kafka topics used by the task queue system.
 *
 * <p>Spring Kafka's {@code KafkaAdmin} automatically creates or verifies these
 * topics on application startup. In production, set {@code spring.kafka.admin.auto-create}
 * to {@code false} and provision topics via Terraform / the ops runbook instead.
 *
 * <h3>Topic layout</h3>
 * <pre>
 *   task.high    — 6 partitions  — HIGH-priority jobs (time-sensitive, user-facing)
 *   task.medium  — 3 partitions  — MEDIUM-priority jobs (default)
 *   task.low     — 1 partition   — LOW-priority jobs (bulk / batch)
 *   task.dlq     — 1 partition   — Dead-letter queue (jobs that exhausted all retries)
 * </pre>
 *
 * <p>All topic names, partition counts, and the replication factor are
 * externalised as environment variables so the same image runs locally
 * (replication=1) and in AWS MSK (replication=3) without code changes.
 */
@Configuration
public class KafkaTopicConfig {

    // ── Topic names ──────────────────────────────────────────────────────────

    @Value("${kafka.topics.high}")
    private String highTopic;

    @Value("${kafka.topics.medium}")
    private String mediumTopic;

    @Value("${kafka.topics.low}")
    private String lowTopic;

    @Value("${kafka.topics.dlq}")
    private String dlqTopic;

    // ── Partition counts ─────────────────────────────────────────────────────

    /** More partitions = higher throughput ceiling for HIGH-priority work. */
    @Value("${kafka.partitions.high:6}")
    private int highPartitions;

    @Value("${kafka.partitions.medium:3}")
    private int mediumPartitions;

    /** Single partition intentionally limits throughput for LOW-priority jobs. */
    @Value("${kafka.partitions.low:1}")
    private int lowPartitions;

    // ── Replication ──────────────────────────────────────────────────────────

    /**
     * 1 for local Docker Compose (single Kafka broker).
     * 3 for AWS MSK production (set via KAFKA_REPLICATION_FACTOR env var).
     */
    @Value("${kafka.replication-factor:1}")
    private int replicationFactor;

    // ── Retention ────────────────────────────────────────────────────────────

    private static final long PRIORITY_TOPIC_RETENTION_MS =
            Duration.ofDays(7).toMillis();

    private static final long DLQ_TOPIC_RETENTION_MS =
            Duration.ofDays(30).toMillis();

    // ── Topic beans ──────────────────────────────────────────────────────────

    /**
     * HIGH priority topic — 6 partitions allow up to 6 concurrent consumer
     * threads to process in parallel within the same consumer group.
     */
    @Bean
    public NewTopic highPriorityTopic() {
        return TopicBuilder.name(highTopic)
                .partitions(highPartitions)
                .replicas(replicationFactor)
                .config(TopicConfig.RETENTION_MS_CONFIG,
                        String.valueOf(PRIORITY_TOPIC_RETENTION_MS))
                .build();
    }

    /**
     * MEDIUM priority topic — the default lane; handles most production traffic.
     */
    @Bean
    public NewTopic mediumPriorityTopic() {
        return TopicBuilder.name(mediumTopic)
                .partitions(mediumPartitions)
                .replicas(replicationFactor)
                .config(TopicConfig.RETENTION_MS_CONFIG,
                        String.valueOf(PRIORITY_TOPIC_RETENTION_MS))
                .build();
    }

    /**
     * LOW priority topic — single partition deliberately limits throughput
     * so bulk jobs never starve the HIGH/MEDIUM consumers.
     */
    @Bean
    public NewTopic lowPriorityTopic() {
        return TopicBuilder.name(lowTopic)
                .partitions(lowPartitions)
                .replicas(replicationFactor)
                .config(TopicConfig.RETENTION_MS_CONFIG,
                        String.valueOf(PRIORITY_TOPIC_RETENTION_MS))
                .build();
    }

    /**
     * Dead-letter queue — single partition; 30-day retention gives operators
     * a long window for inspection and manual replay via the requeue endpoint.
     */
    @Bean
    public NewTopic dlqTopic() {
        return TopicBuilder.name(dlqTopic)
                .partitions(1)
                .replicas(replicationFactor)
                .config(TopicConfig.RETENTION_MS_CONFIG,
                        String.valueOf(DLQ_TOPIC_RETENTION_MS))
                .build();
    }
}
