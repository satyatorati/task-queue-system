package com.satya.taskqueue.worker.kafka;

import com.satya.taskqueue.core.domain.JobPriority;

/**
 * Maps a {@link JobPriority} to its Kafka topic name.
 *
 * <p>Plain Java — no Spring annotations — so it can be instantiated directly
 * in unit tests without a Spring context. Registered as a {@code @Bean} in
 * {@link com.satya.taskqueue.worker.config.WorkerConfig}.
 *
 * <p>Mirrors the scheduler-service router; kept in its own module to avoid a
 * circular dependency between modules and to allow independent topic name
 * configuration per service.
 */
public class JobTopicRouter {

    private final String highTopic;
    private final String mediumTopic;
    private final String lowTopic;
    private final String dlqTopic;

    public JobTopicRouter(String highTopic, String mediumTopic, String lowTopic, String dlqTopic) {
        this.highTopic   = highTopic;
        this.mediumTopic = mediumTopic;
        this.lowTopic    = lowTopic;
        this.dlqTopic    = dlqTopic;
    }

    /**
     * Returns the Kafka topic name for the given priority.
     *
     * @throws IllegalArgumentException if {@code priority} is {@code null}
     */
    public String topicFor(JobPriority priority) {
        if (priority == null) {
            throw new IllegalArgumentException("priority must not be null");
        }
        return switch (priority) {
            case HIGH   -> highTopic;
            case MEDIUM -> mediumTopic;
            case LOW    -> lowTopic;
        };
    }

    /** Returns the dead-letter queue topic name. */
    public String dlqTopic() {
        return dlqTopic;
    }
}
