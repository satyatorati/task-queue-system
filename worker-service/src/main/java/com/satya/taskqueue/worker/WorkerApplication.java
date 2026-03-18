package com.satya.taskqueue.worker;

import com.satya.taskqueue.worker.config.WorkerProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.domain.EntityScan;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Entry point for the Worker Service.
 *
 * <p>Responsibilities:
 * <ul>
 *   <li>Consumes {@link com.satya.taskqueue.core.event.JobEvent}s from
 *       {@code task.high}, {@code task.medium}, and {@code task.low} Kafka topics</li>
 *   <li>Executes jobs via pluggable {@code JobHandler} implementations</li>
 *   <li>Applies exponential backoff between retry attempts</li>
 *   <li>Routes exhausted jobs to the {@code task.dlq} topic and marks them {@code DEAD}</li>
 *   <li>Writes job status updates to Redis after every state transition</li>
 * </ul>
 *
 * <p><b>Schema ownership</b>: This service does NOT run Flyway migrations
 * ({@code spring.flyway.enabled=false}). The {@code scheduler-service} is the
 * sole schema owner. Both services share the same PostgreSQL {@code taskqueue} database.
 *
 * <p>{@code @EntityScan} points to the {@code core} module where JPA entities live.
 * {@code @EnableJpaRepositories} is scoped to this module's own repository package.
 */
@SpringBootApplication
@EntityScan(basePackages = "com.satya.taskqueue.core.domain")
@EnableJpaRepositories(basePackages = "com.satya.taskqueue.worker.repository")
@EnableScheduling
@EnableConfigurationProperties(WorkerProperties.class)
public class WorkerApplication {

    public static void main(String[] args) {
        SpringApplication.run(WorkerApplication.class, args);
    }
}
