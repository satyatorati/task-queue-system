package com.satya.taskqueue.scheduler.kafka;

import com.satya.taskqueue.core.domain.JobPriority;

/**
 * Maps a {@link JobPriority} to the Kafka topic name the job should be published to.
 *
 * <h3>Design: plain Java — no Spring annotations</h3>
 * <p>This class carries no {@code @Component} or {@code @Service} annotation.
 * It is instantiated as a {@code @Bean} in {@link com.satya.taskqueue.scheduler.config.AppConfig}
 * with the topic names injected via {@code @Value}. This means unit tests can create
 * the router directly with arbitrary topic names — no Spring context required.
 *
 * <pre>{@code
 * // In a unit test:
 * JobTopicRouter router = new JobTopicRouter("task.high", "task.medium", "task.low");
 * assertThat(router.topicFor(JobPriority.HIGH)).isEqualTo("task.high");
 * }</pre>
 */
public class JobTopicRouter {

    private final String highTopic;
    private final String mediumTopic;
    private final String lowTopic;

    public JobTopicRouter(String highTopic, String mediumTopic, String lowTopic) {
        this.highTopic   = highTopic;
        this.mediumTopic = mediumTopic;
        this.lowTopic    = lowTopic;
    }

    /**
     * Returns the Kafka topic name for the given priority.
     *
     * @param priority job priority (must not be {@code null})
     * @return the corresponding Kafka topic name
     * @throws IllegalArgumentException if priority is {@code null} or unrecognised
     */
    public String topicFor(JobPriority priority) {
        if (priority == null) {
            throw new IllegalArgumentException("JobPriority must not be null");
        }
        return switch (priority) {
            case HIGH   -> highTopic;
            case MEDIUM -> mediumTopic;
            case LOW    -> lowTopic;
        };
    }
}
