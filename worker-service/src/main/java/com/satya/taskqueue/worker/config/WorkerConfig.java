package com.satya.taskqueue.worker.config;

import com.satya.taskqueue.worker.kafka.JobTopicRouter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Wires up plain-Java beans that need Spring-managed injection
 * but should remain testable without a full Spring context.
 */
@Configuration
public class WorkerConfig {

    @Bean
    public JobTopicRouter jobTopicRouter(
            @Value("${kafka.topics.high:task.high}")   String high,
            @Value("${kafka.topics.medium:task.medium}") String medium,
            @Value("${kafka.topics.low:task.low}")     String low,
            @Value("${kafka.topics.dlq:task.dlq}")     String dlq) {
        return new JobTopicRouter(high, medium, low, dlq);
    }
}
