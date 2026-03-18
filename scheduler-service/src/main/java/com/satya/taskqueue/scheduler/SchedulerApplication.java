package com.satya.taskqueue.scheduler;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.domain.EntityScan;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;

/**
 * Entry point for the Scheduler Service.
 *
 * <p>Responsibilities:
 * <ul>
 *   <li>Exposes the job submission REST API (port 8080)</li>
 *   <li>Publishes {@link com.satya.taskqueue.core.event.JobEvent}s to Kafka priority topics</li>
 *   <li>Owns the PostgreSQL schema — runs Flyway migrations on startup</li>
 *   <li>Maintains a Redis cache of recent job statuses for low-latency reads</li>
 * </ul>
 *
 * <p>{@code @EntityScan} points to the {@code core} module where JPA entities live.
 * {@code @EnableJpaRepositories} is scoped to this module's repository package.
 */
@SpringBootApplication
@EntityScan(basePackages = "com.satya.taskqueue.core.domain")
@EnableJpaRepositories(basePackages = "com.satya.taskqueue.scheduler.repository")
public class SchedulerApplication {

    public static void main(String[] args) {
        SpringApplication.run(SchedulerApplication.class, args);
    }
}
