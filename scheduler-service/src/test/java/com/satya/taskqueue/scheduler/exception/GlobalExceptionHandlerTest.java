package com.satya.taskqueue.scheduler.exception;

import com.satya.taskqueue.core.domain.JobStatus;
import com.satya.taskqueue.core.exception.DuplicateJobException;
import com.satya.taskqueue.core.exception.InvalidJobStateException;
import com.satya.taskqueue.core.exception.JobNotFoundException;
import com.satya.taskqueue.scheduler.kafka.KafkaPublishException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.validation.BeanPropertyBindingResult;
import org.springframework.validation.FieldError;
import org.springframework.web.bind.MethodArgumentNotValidException;

import java.util.UUID;

import static org.assertj.core.api.Assertions.*;

/**
 * Unit tests for {@link GlobalExceptionHandler} response shapes.
 *
 * No Spring context — handler methods are called directly.
 * This keeps tests fast and decoupled from HTTP dispatch mechanics.
 */
class GlobalExceptionHandlerTest {

    private GlobalExceptionHandler handler;
    private MockHttpServletRequest request;

    @BeforeEach
    void setUp() {
        handler = new GlobalExceptionHandler();
        request = new MockHttpServletRequest("GET", "/api/v1/jobs/test-id");
    }

    // ── 404 ───────────────────────────────────────────────────────────────────

    @Test
    void handleJobNotFound_returns404WithCorrectShape() {
        UUID id = UUID.randomUUID();
        ProblemDetail pd = handler.handleJobNotFound(
                new JobNotFoundException(id), request);

        assertThat(pd.getStatus()).isEqualTo(HttpStatus.NOT_FOUND.value());
        assertThat(pd.getTitle()).isEqualTo("Job Not Found");
        assertThat(pd.getDetail()).contains(id.toString());
        assertThat(pd.getInstance().toString()).isEqualTo("/api/v1/jobs/test-id");
        assertThat(pd.getProperties()).containsKey("timestamp");
    }

    // ── 409 ───────────────────────────────────────────────────────────────────

    @Test
    void handleDuplicateJob_returns409WithIdempotencyKey() {
        String key = "my-idem-key";
        ProblemDetail pd = handler.handleDuplicateJob(
                new DuplicateJobException(key), request);

        assertThat(pd.getStatus()).isEqualTo(HttpStatus.CONFLICT.value());
        assertThat(pd.getTitle()).isEqualTo("Duplicate Job");
        assertThat(pd.getDetail()).contains(key);
        assertThat(pd.getProperties()).containsEntry("idempotencyKey", key);
    }

    @Test
    void handleInvalidJobState_returns409WithJobIdAndStatus() {
        UUID id = UUID.randomUUID();
        ProblemDetail pd = handler.handleInvalidJobState(
                new InvalidJobStateException(id, JobStatus.COMPLETED, "cancel"), request);

        assertThat(pd.getStatus()).isEqualTo(HttpStatus.CONFLICT.value());
        assertThat(pd.getTitle()).isEqualTo("Invalid Job State");
        assertThat(pd.getProperties()).containsKey("jobId");
        assertThat(pd.getProperties()).containsKey("currentStatus");
    }

    @Test
    void handleIllegalState_returns409() {
        ProblemDetail pd = handler.handleIllegalState(
                new IllegalStateException("Cannot transition from COMPLETED"), request);

        assertThat(pd.getStatus()).isEqualTo(HttpStatus.CONFLICT.value());
        assertThat(pd.getTitle()).isEqualTo("Illegal State Transition");
        assertThat(pd.getDetail()).contains("COMPLETED");
    }

    // ── 400 ───────────────────────────────────────────────────────────────────

    @Test
    void handleValidationErrors_returns400WithViolationsMap() throws Exception {
        // Build a MethodArgumentNotValidException with two field errors
        BeanPropertyBindingResult bindingResult =
                new BeanPropertyBindingResult(new Object(), "jobRequest");
        bindingResult.addError(
                new FieldError("jobRequest", "jobType", "must not be blank"));
        bindingResult.addError(
                new FieldError("jobRequest", "payload", "must not be blank"));

        MethodArgumentNotValidException ex =
                new MethodArgumentNotValidException(null, bindingResult);

        ProblemDetail pd = handler.handleValidationErrors(ex, request);

        assertThat(pd.getStatus()).isEqualTo(HttpStatus.BAD_REQUEST.value());
        assertThat(pd.getTitle()).isEqualTo("Validation Error");

        @SuppressWarnings("unchecked")
        var violations = (java.util.Map<String, String>) pd.getProperties().get("violations");
        assertThat(violations)
                .containsEntry("jobType", "must not be blank")
                .containsEntry("payload", "must not be blank");
    }

    // ── 503 ───────────────────────────────────────────────────────────────────

    @Test
    void handleKafkaPublishFailure_returns503WithJobId() {
        UUID id = UUID.randomUUID();
        ProblemDetail pd = handler.handleKafkaPublishFailure(
                new KafkaPublishException(id, new RuntimeException("broker down")),
                request);

        assertThat(pd.getStatus()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE.value());
        assertThat(pd.getTitle()).isEqualTo("Kafka Publish Failed");
        assertThat(pd.getProperties()).containsKey("jobId");
    }

    // ── 500 ───────────────────────────────────────────────────────────────────

    @Test
    void handleUnexpected_returns500() {
        ProblemDetail pd = handler.handleUnexpected(
                new RuntimeException("boom"), request);

        assertThat(pd.getStatus()).isEqualTo(HttpStatus.INTERNAL_SERVER_ERROR.value());
        assertThat(pd.getTitle()).isEqualTo("Internal Server Error");
        assertThat(pd.getDetail()).isEqualTo("An unexpected error occurred");
    }
}
