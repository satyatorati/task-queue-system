package com.satya.taskqueue.worker.service;

import com.satya.taskqueue.core.domain.Job;
import com.satya.taskqueue.core.domain.JobPriority;
import com.satya.taskqueue.core.exception.NonRetriableJobException;
import com.satya.taskqueue.core.exception.RetriableJobException;
import com.satya.taskqueue.worker.handler.JobHandler;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.*;

/**
 * Unit tests for {@link JobExecutorService}.
 *
 * Uses hand-crafted stub handlers — no Mockito, no Spring context.
 */
class JobExecutorServiceTest {

    // ── Stub handlers ─────────────────────────────────────────────────────────

    static class SuccessHandler implements JobHandler {
        boolean called = false;
        @Override public String supportedType() { return "ALWAYS_OK"; }
        @Override public void handle(Job job) { called = true; }
    }

    static class RetriableHandler implements JobHandler {
        @Override public String supportedType() { return "TRANSIENT_FAIL"; }
        @Override public void handle(Job job) {
            throw new RetriableJobException("timeout");
        }
    }

    static class NonRetriableHandler implements JobHandler {
        @Override public String supportedType() { return "PERM_FAIL"; }
        @Override public void handle(Job job) {
            throw new NonRetriableJobException("schema invalid");
        }
    }

    // ── Test setup ────────────────────────────────────────────────────────────

    private SuccessHandler     successHandler;
    private JobExecutorService executor;

    @BeforeEach
    void setUp() {
        successHandler = new SuccessHandler();
        executor = new JobExecutorService(List.of(
                successHandler,
                new RetriableHandler(),
                new NonRetriableHandler()
        ));
    }

    // ── Tests ─────────────────────────────────────────────────────────────────

    @Test
    void execute_knownType_delegatesToHandler() {
        executor.execute(jobOfType("ALWAYS_OK"));
        assertThat(successHandler.called).isTrue();
    }

    @Test
    void execute_unknownType_throwsNonRetriableJobException() {
        assertThatThrownBy(() -> executor.execute(jobOfType("UNKNOWN_TYPE")))
                .isInstanceOf(NonRetriableJobException.class)
                .hasMessageContaining("UNKNOWN_TYPE");
    }

    @Test
    void execute_retriableHandler_propagatesRetriableJobException() {
        assertThatThrownBy(() -> executor.execute(jobOfType("TRANSIENT_FAIL")))
                .isInstanceOf(RetriableJobException.class)
                .hasMessageContaining("timeout");
    }

    @Test
    void execute_nonRetriableHandler_propagatesNonRetriableJobException() {
        assertThatThrownBy(() -> executor.execute(jobOfType("PERM_FAIL")))
                .isInstanceOf(NonRetriableJobException.class)
                .hasMessageContaining("schema invalid");
    }

    @Test
    void constructor_withNoHandlers_executesUnknownTypeAsNonRetriable() {
        JobExecutorService emptyExecutor = new JobExecutorService(List.of());
        assertThatThrownBy(() -> emptyExecutor.execute(jobOfType("ANYTHING")))
                .isInstanceOf(NonRetriableJobException.class);
    }

    // ── Helper ────────────────────────────────────────────────────────────────

    private Job jobOfType(String jobType) {
        return Job.create(
                UUID.randomUUID().toString(),
                jobType,
                "{}",
                JobPriority.MEDIUM,
                3,
                null,
                null);
    }
}
