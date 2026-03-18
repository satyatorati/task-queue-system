package com.satya.taskqueue.worker.retry;

import com.satya.taskqueue.core.domain.Job;
import com.satya.taskqueue.core.domain.JobPriority;
import com.satya.taskqueue.core.domain.JobStatus;
import com.satya.taskqueue.core.event.JobEvent;
import com.satya.taskqueue.core.exception.NonRetriableJobException;
import com.satya.taskqueue.worker.cache.JobStatusCacheService;
import com.satya.taskqueue.worker.config.WorkerProperties;
import com.satya.taskqueue.worker.kafka.JobTopicRouter;
import com.satya.taskqueue.worker.repository.JobRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

/**
 * Unit tests for {@link RetryHandler}.
 *
 * No Spring context — all dependencies mocked via Mockito.
 */
@ExtendWith(MockitoExtension.class)
class RetryHandlerTest {

    @Mock JobRepository                   jobRepository;
    @Mock JobStatusCacheService           cache;
    @Mock KafkaTemplate<String, JobEvent> kafkaTemplate;
    @Mock JobTopicRouter                  topicRouter;

    private RetryHandler handler;

    private static final long INITIAL_DELAY_MS = 5_000L;
    private static final long MAX_DELAY_MS     = 300_000L;

    @BeforeEach
    void setUp() {
        WorkerProperties props = new WorkerProperties(
                new WorkerProperties.RetrySettings(INITIAL_DELAY_MS, MAX_DELAY_MS),
                new WorkerProperties.ConsumerSettings(10, 50)
        );
        handler = new RetryHandler(jobRepository, cache, kafkaTemplate, topicRouter, props);
    }

    // ── Backoff formula ───────────────────────────────────────────────────────

    @ParameterizedTest(name = "retryCount={0} → expected delay={1} ms")
    @CsvSource({
            "0,  5000",    // 5000 * 2^0 = 5000
            "1, 10000",    // 5000 * 2^1 = 10000
            "2, 20000",    // 5000 * 2^2 = 20000
            "3, 40000",    // 5000 * 2^3 = 40000
            "6, 300000",   // 5000 * 2^6 = 320000 → capped at 300000
    })
    void computeBackoffMs_appliesExponentialBackoffWithCap(int retryCount, long expectedDelayMs) {
        assertThat(handler.computeBackoffMs(retryCount)).isEqualTo(expectedDelayMs);
    }

    @Test
    void computeBackoffMs_largeRetryCount_doesNotOverflow() {
        // retryCount=100 would overflow without the shift cap — must return maxDelay
        assertThat(handler.computeBackoffMs(100)).isEqualTo(MAX_DELAY_MS);
    }

    // ── Success path ──────────────────────────────────────────────────────────

    @Test
    void markSuccess_transitionsToCompleted_andUpdatesCache() {
        Job job = inProgressJob(3);

        handler.markSuccess(job);

        assertThat(job.getStatus()).isEqualTo(JobStatus.COMPLETED);
        verify(jobRepository).save(job);
        verify(cache).put(job);
        verifyNoInteractions(kafkaTemplate);
    }

    // ── Retriable failure — retries remaining ─────────────────────────────────

    @Test
    void handleRetriableFailure_withBudgetRemaining_reenqueuesAndSetsFailed() {
        Job job = inProgressJob(3);  // maxRetries=3, retryCount=0 → 2 retries left after increment
        when(topicRouter.topicFor(JobPriority.HIGH)).thenReturn("task.high");

        handler.handleRetriableFailure(job, "timeout");

        assertThat(job.getStatus()).isEqualTo(JobStatus.FAILED);
        assertThat(job.getNextRetryAt()).isNotNull();
        verify(jobRepository).save(job);
        verify(cache).put(job);
        verify(kafkaTemplate).send(eq("task.high"), eq(job.getId().toString()), any(JobEvent.class));
        verify(topicRouter, never()).dlqTopic();
    }

    // ── Retriable failure — retries exhausted ────────────────────────────────

    @Test
    void handleRetriableFailure_retriesExhausted_routesToDlq() {
        Job job = inProgressJob(1);  // maxRetries=1, retryCount=0 → exhausted after increment
        when(topicRouter.dlqTopic()).thenReturn("task.dlq");

        handler.handleRetriableFailure(job, "timeout");

        assertThat(job.getStatus()).isEqualTo(JobStatus.DEAD);
        verify(kafkaTemplate).send(eq("task.dlq"), eq(job.getId().toString()), any(JobEvent.class));
        verify(topicRouter, never()).topicFor(any());
    }

    // ── Non-retriable failure ─────────────────────────────────────────────────

    @Test
    void handleNonRetriableFailure_marksDeadAndPublishesToDlq() {
        Job job = inProgressJob(3);
        when(topicRouter.dlqTopic()).thenReturn("task.dlq");

        handler.handleNonRetriableFailure(job, new NonRetriableJobException("No handler for type"));

        assertThat(job.getStatus()).isEqualTo(JobStatus.DEAD);
        assertThat(job.getFailureReason()).isEqualTo("No handler for type");
        verify(jobRepository).save(job);
        verify(cache).put(job);
        verify(kafkaTemplate).send(eq("task.dlq"), eq(job.getId().toString()), any(JobEvent.class));
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    private Job inProgressJob(int maxRetries) {
        Job job = Job.create(
                UUID.randomUUID().toString(),
                "EMAIL_SEND",
                "{\"to\":\"x@example.com\"}",
                JobPriority.HIGH,
                maxRetries,
                null,
                null);
        job.markInProgress();
        return job;
    }
}
