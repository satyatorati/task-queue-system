package com.satya.taskqueue.scheduler.config;

import com.satya.taskqueue.scheduler.kafka.JobTopicRouter;
import com.satya.taskqueue.scheduler.security.ApiKeyAuthFilter;
import jakarta.persistence.EntityManagerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.core.Ordered;
import org.springframework.orm.jpa.JpaTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * Central application wiring: binds {@link AppProperties}, registers the
 * {@link JobTopicRouter} bean, and registers the API-key servlet filter.
 */
@Configuration
@EnableConfigurationProperties(AppProperties.class)
public class AppConfig {

    // ── Transaction manager ───────────────────────────────────────────────────

    /**
     * Marks the JPA transaction manager as @Primary so that @Transactional
     * defaults to JPA, not Kafka. Kafka transactions are handled explicitly
     * via kafkaTemplate.executeInTransaction() in JobProducerService.
     */
    @Bean
    @Primary
    public PlatformTransactionManager transactionManager(EntityManagerFactory emf) {
        return new JpaTransactionManager(emf);
    }

    // ── Topic router ─────────────────────────────────────────────────────────

    /**
     * Plain-Java {@link JobTopicRouter} exposed as a Spring bean.
     * Constructed with topic names from {@code application.yml} so it can
     * be unit-tested directly without a Spring context.
     */
    @Bean
    public JobTopicRouter jobTopicRouter(
            @Value("${kafka.topics.high}")   String highTopic,
            @Value("${kafka.topics.medium}") String mediumTopic,
            @Value("${kafka.topics.low}")    String lowTopic) {
        return new JobTopicRouter(highTopic, mediumTopic, lowTopic);
    }

    // ── API-key filter ────────────────────────────────────────────────────────

    /**
     * Registers {@link ApiKeyAuthFilter} only on {@code /api/**} URL patterns.
     * Actuator ({@code /actuator/**}) and any other management endpoints are
     * excluded automatically because they don't match the pattern.
     *
     * <p>The filter is NOT declared as a {@code @Component} — if it were, Spring
     * Boot would also auto-register it for all URLs, causing double-filtering.
     */
    @Bean
    public FilterRegistrationBean<ApiKeyAuthFilter> apiKeyFilterRegistration(
            AppProperties appProperties) {

        ApiKeyAuthFilter filter = new ApiKeyAuthFilter(appProperties.apiKeys());

        FilterRegistrationBean<ApiKeyAuthFilter> registration =
                new FilterRegistrationBean<>(filter);
        registration.addUrlPatterns("/api/*");
        registration.setOrder(Ordered.HIGHEST_PRECEDENCE);
        registration.setName("apiKeyAuthFilter");
        return registration;
    }
}
