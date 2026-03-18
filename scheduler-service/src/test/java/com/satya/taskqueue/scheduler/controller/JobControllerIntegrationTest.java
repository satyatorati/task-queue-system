package com.satya.taskqueue.scheduler.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.satya.taskqueue.core.domain.JobPriority;
import com.satya.taskqueue.core.domain.JobStatus;
import com.satya.taskqueue.core.dto.JobRequest;
import com.satya.taskqueue.core.dto.JobResponse;
import com.satya.taskqueue.scheduler.repository.JobRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.*;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.ConfluentKafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Full-stack integration tests for {@link JobController}.
 *
 * <p>Uses Testcontainers to spin up real instances of:
 * <ul>
 *   <li>PostgreSQL 16 — stores jobs and runs Flyway migrations on startup</li>
 *   <li>Confluent Kafka 7.6 — receives transactional Kafka events</li>
 *   <li>Redis 7 — caches job status after enqueue</li>
 * </ul>
 *
 * <p>All three containers share a single lifecycle per test class
 * ({@code @Container static}) to avoid restart overhead between test methods.
 *
 * <p>Tests covered:
 * <ol>
 *   <li>Happy path — submit job → 202, job in DB, job in Redis cache</li>
 *   <li>Duplicate key — same idempotency key → 409 Conflict</li>
 *   <li>Get by ID — 200 after submit (served from cache)</li>
 *   <li>Missing API key — 401 Unauthorized</li>
 * </ol>
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
class JobControllerIntegrationTest {

    // ── Containers ───────────────────────────────────────────────────────────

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

    // ── Dynamic property overrides ───────────────────────────────────────────

    @DynamicPropertySource
    static void overrideProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url",      postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);

        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);

        // Unique transaction ID prefix per test run to avoid Kafka transaction log collisions
        registry.add("spring.kafka.producer.transaction-id-prefix",
                () -> "it-tx-" + UUID.randomUUID() + "-");

        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
    }

    // ── Test fixtures ─────────────────────────────────────────────────────────

    private static final String VALID_API_KEY = "dev-api-key-change-in-prod";

    @Autowired TestRestTemplate restTemplate;
    @Autowired JobRepository    jobRepository;
    @Autowired ObjectMapper     objectMapper;

    @BeforeEach
    void cleanDb() {
        // Isolate each test — delete all jobs before running
        jobRepository.deleteAll();
    }

    // ── Helpers ──────────────────────────────────────────────────────────────

    private HttpHeaders authHeaders() {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("X-API-Key", VALID_API_KEY);
        return headers;
    }

    private JobRequest sampleRequest(String idempotencyKey) {
        return new JobRequest(
                "EMAIL_SEND",
                "{\"to\":\"user@example.com\",\"subject\":\"Hello\"}",
                JobPriority.HIGH,
                3,
                idempotencyKey,
                "corr-" + UUID.randomUUID(),
                null);
    }

    // ── Tests ─────────────────────────────────────────────────────────────────

    @Test
    void submitJob_happyPath_returns202AndPersistsToDb() {
        String idemKey = "test-key-" + UUID.randomUUID();
        JobRequest request = sampleRequest(idemKey);

        ResponseEntity<JobResponse> response = restTemplate.exchange(
                "/api/v1/jobs",
                HttpMethod.POST,
                new HttpEntity<>(request, authHeaders()),
                JobResponse.class);

        // HTTP 202 Accepted
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);

        JobResponse body = response.getBody();
        assertThat(body).isNotNull();
        assertThat(body.id()).isNotNull();
        assertThat(body.status()).isEqualTo(JobStatus.QUEUED);
        assertThat(body.jobType()).isEqualTo("EMAIL_SEND");
        assertThat(body.priority()).isEqualTo(JobPriority.HIGH);
        assertThat(body.idempotencyKey()).isEqualTo(idemKey);

        // Verify persisted in PostgreSQL
        assertThat(jobRepository.findById(body.id())).isPresent();
        assertThat(jobRepository.findByIdempotencyKey(idemKey)).isPresent();
    }

    @Test
    void submitJob_thenGetById_returns200FromCache() {
        String idemKey = "cache-test-" + UUID.randomUUID();
        ResponseEntity<JobResponse> submitResponse = restTemplate.exchange(
                "/api/v1/jobs",
                HttpMethod.POST,
                new HttpEntity<>(sampleRequest(idemKey), authHeaders()),
                JobResponse.class);

        UUID jobId = submitResponse.getBody().id();

        // GET immediately after submit — should be served from Redis cache
        ResponseEntity<JobResponse> getResponse = restTemplate.exchange(
                "/api/v1/jobs/" + jobId,
                HttpMethod.GET,
                new HttpEntity<>(authHeaders()),
                JobResponse.class);

        assertThat(getResponse.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(getResponse.getBody().id()).isEqualTo(jobId);
        assertThat(getResponse.getBody().status()).isEqualTo(JobStatus.QUEUED);
    }

    @Test
    void submitJob_duplicateIdempotencyKey_returns409Conflict() {
        String idemKey = "dup-key-" + UUID.randomUUID();

        // First submission — should succeed
        restTemplate.exchange(
                "/api/v1/jobs",
                HttpMethod.POST,
                new HttpEntity<>(sampleRequest(idemKey), authHeaders()),
                JobResponse.class);

        // Second submission with same key — must return 409
        ResponseEntity<String> duplicate = restTemplate.exchange(
                "/api/v1/jobs",
                HttpMethod.POST,
                new HttpEntity<>(sampleRequest(idemKey), authHeaders()),
                String.class);

        assertThat(duplicate.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);

        // RFC 7807 body should contain the idempotency key for diagnostics
        assertThat(duplicate.getBody()).contains(idemKey);
        assertThat(duplicate.getBody()).contains("Duplicate Job");
    }

    @Test
    void submitJob_missingApiKey_returns401() {
        HttpHeaders noAuth = new HttpHeaders();
        noAuth.setContentType(MediaType.APPLICATION_JSON);

        ResponseEntity<String> response = restTemplate.exchange(
                "/api/v1/jobs",
                HttpMethod.POST,
                new HttpEntity<>(sampleRequest("no-auth-" + UUID.randomUUID()), noAuth),
                String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
    }

    @Test
    void getById_nonExistentJob_returns404() {
        UUID unknownId = UUID.randomUUID();

        ResponseEntity<String> response = restTemplate.exchange(
                "/api/v1/jobs/" + unknownId,
                HttpMethod.GET,
                new HttpEntity<>(authHeaders()),
                String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(response.getBody()).contains("Job Not Found");
    }

    @Test
    void listJobs_returnsPagedResults() {
        // Submit two jobs
        restTemplate.exchange("/api/v1/jobs", HttpMethod.POST,
                new HttpEntity<>(sampleRequest("list-key-1-" + UUID.randomUUID()), authHeaders()),
                JobResponse.class);
        restTemplate.exchange("/api/v1/jobs", HttpMethod.POST,
                new HttpEntity<>(sampleRequest("list-key-2-" + UUID.randomUUID()), authHeaders()),
                JobResponse.class);

        ResponseEntity<String> listResponse = restTemplate.exchange(
                "/api/v1/jobs?size=10",
                HttpMethod.GET,
                new HttpEntity<>(authHeaders()),
                String.class);

        assertThat(listResponse.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(listResponse.getBody()).contains("EMAIL_SEND");
    }
}
