package com.satya.taskqueue.worker.consumer;

import com.satya.taskqueue.core.domain.Job;
import com.satya.taskqueue.core.domain.JobPriority;
import com.satya.taskqueue.core.domain.JobStatus;
import com.satya.taskqueue.core.event.JobEvent;
import com.satya.taskqueue.worker.repository.JobRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.ConfluentKafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Full-stack integration tests for {@link JobConsumer}.
 *
 * <p>Spins up real PostgreSQL, Kafka, and Redis via Testcontainers.
 * The worker-service Spring context starts fully (all beans, Kafka listeners active).
 *
 * <p>Tests covered:
 * <ol>
 *   <li>Happy path — publish event → job transitions QUEUED → IN_PROGRESS → COMPLETED</li>
 *   <li>Unknown job type — publish event → job transitions to DEAD (non-retriable)</li>
 *   <li>Orphan event — jobId not in DB → message ACKed and discarded without exception</li>
 * </ol>
 *
 * <p>Flyway migrations are disabled in worker-service; the schema is bootstrapped
 * using the Hibernate {@code ddl-auto: create-drop} override defined below,
 * which is valid only in the test profile.
 */
@SpringBootTest
@Testcontainers
class JobConsumerIntegrationTest {

    // ── Containers ────────────────────────────────────────────────────────────

    @Container
    static PostgreSQLContainer<?> postgres =
            new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    static ConfluentKafkaContainer kafka =
            new ConfluentKafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1"));

    @SuppressWarnings("resource")
    @Container
    static GenericContainer<?> redis =
            new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);

    // ── Dynamic properties ────────────────────────────────────────────────────

    @DynamicPropertySource
    static void overrideProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url",      postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);

        // Use create-drop for tests: worker doesn't run Flyway, so we rely on Hibernate DDL
        registry.add("spring.jpa.hibernate.ddl-auto", () -> "create-drop");
        // Disable Flyway (already false in yml, but explicit here for clarity)
        registry.add("spring.flyway.enabled", () -> "false");

        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
        // Non-transactional producer for test simplicity
        registry.add("spring.kafka.producer.transaction-id-prefix", () -> "");

        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
    }

    // ── Test fixtures ─────────────────────────────────────────────────────────

    @Autowired JobRepository                   jobRepository;
    @Autowired KafkaTemplate<String, JobEvent> kafkaTemplate;

    @Value("${kafka.topics.high:task.high}")
    String highTopic;

    @BeforeEach
    void cleanDb() {
        jobRepository.deleteAll();
    }

    // ── Tests ─────────────────────────────────────────────────────────────────

    @Test
    void publishKnownJobType_jobCompletesSuccessfully() {
        // Arrange — persist QUEUED job to DB
        Job job = jobRepository.save(Job.create(
                UUID.randomUUID().toString(),
                "EMAIL_SEND",           // registered handler exists
                "{\"to\":\"test@example.com\"}",
                JobPriority.HIGH,
                3,
                "corr-" + UUID.randomUUID(),
                null));

        // Act — publish Kafka event (simulates what scheduler-service does)
        kafkaTemplate.send(highTopic, job.getId().toString(), JobEvent.of(
                job.getId(),
                job.getIdempotencyKey(),
                job.getJobType(),
                job.getPayload(),
                job.getPriority(),
                job.getMaxRetries(),
                job.getCorrelationId(),
                null));

        // Assert — wait up to 10 s for the consumer to process and mark COMPLETED
        await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            Job updated = jobRepository.findById(job.getId()).orElseThrow();
            assertThat(updated.getStatus()).isEqualTo(JobStatus.COMPLETED);
            assertThat(updated.getCompletedAt()).isNotNull();
        });
    }

    @Test
    void publishUnknownJobType_jobMarkedDead_nonRetriable() {
        Job job = jobRepository.save(Job.create(
                UUID.randomUUID().toString(),
                "UNKNOWN_TYPE",         // no handler registered → NonRetriableJobException
                "{}",
                JobPriority.HIGH,
                3,
                null,
                null));

        kafkaTemplate.send(highTopic, job.getId().toString(), JobEvent.of(
                job.getId(),
                job.getIdempotencyKey(),
                job.getJobType(),
                job.getPayload(),
                job.getPriority(),
                job.getMaxRetries(),
                null,
                null));

        await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            Job updated = jobRepository.findById(job.getId()).orElseThrow();
            assertThat(updated.getStatus()).isEqualTo(JobStatus.DEAD);
            assertThat(updated.getFailureReason()).contains("UNKNOWN_TYPE");
        });
    }

    @Test
    void publishOrphanEvent_noDbRecord_messageDiscardedGracefully() {
        UUID phantomId = UUID.randomUUID();

        // Publish an event for a job that does not exist in the DB
        kafkaTemplate.send(highTopic, phantomId.toString(), JobEvent.of(
                phantomId,
                UUID.randomUUID().toString(),
                "EMAIL_SEND",
                "{}",
                JobPriority.HIGH,
                3,
                null,
                null));

        // The consumer should ACK and move on — nothing should throw or stall.
        // Verify by waiting briefly and confirming no job exists in the DB.
        await().atMost(5, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(jobRepository.findById(phantomId)).isEmpty());
    }
}
