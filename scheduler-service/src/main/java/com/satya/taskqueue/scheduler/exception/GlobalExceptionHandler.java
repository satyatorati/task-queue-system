package com.satya.taskqueue.scheduler.exception;

import com.satya.taskqueue.core.exception.DuplicateJobException;
import com.satya.taskqueue.core.exception.InvalidJobStateException;
import com.satya.taskqueue.core.exception.JobNotFoundException;
import com.satya.taskqueue.scheduler.kafka.KafkaPublishException;
import jakarta.servlet.http.HttpServletRequest;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.validation.FieldError;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.net.URI;
import java.time.Instant;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Global RFC 7807 error handler for the scheduler-service REST API.
 *
 * <p>All error responses use Spring 6's {@link ProblemDetail} (RFC 7807 / HTTP Problem Details).
 * Every response includes the standard {@code type}, {@code title}, {@code status},
 * {@code detail}, and {@code instance} fields, plus a custom {@code timestamp}.
 *
 * <p>HTTP status to exception mapping:
 * <ul>
 *   <li>400 — validation errors ({@link MethodArgumentNotValidException})</li>
 *   <li>404 — {@link JobNotFoundException}</li>
 *   <li>409 — {@link DuplicateJobException}, {@link InvalidJobStateException},
 *              {@link IllegalStateException} (domain guard violations)</li>
 *   <li>503 — {@link KafkaPublishException} (Kafka unavailable)</li>
 *   <li>500 — all other uncaught exceptions</li>
 * </ul>
 */
@Slf4j
@RestControllerAdvice
public class GlobalExceptionHandler {

    // ── 404 Not Found ─────────────────────────────────────────────────────────

    @ExceptionHandler(JobNotFoundException.class)
    @ResponseStatus(HttpStatus.NOT_FOUND)
    public ProblemDetail handleJobNotFound(JobNotFoundException ex,
                                           HttpServletRequest request) {
        ProblemDetail pd = ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, ex.getMessage());
        pd.setTitle("Job Not Found");
        pd.setInstance(URI.create(request.getRequestURI()));
        pd.setProperty("timestamp", Instant.now());
        return pd;
    }

    // ── 409 Conflict ──────────────────────────────────────────────────────────

    @ExceptionHandler(DuplicateJobException.class)
    @ResponseStatus(HttpStatus.CONFLICT)
    public ProblemDetail handleDuplicateJob(DuplicateJobException ex,
                                            HttpServletRequest request) {
        ProblemDetail pd = ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, ex.getMessage());
        pd.setTitle("Duplicate Job");
        pd.setInstance(URI.create(request.getRequestURI()));
        pd.setProperty("idempotencyKey", ex.getIdempotencyKey());
        pd.setProperty("timestamp", Instant.now());
        return pd;
    }

    @ExceptionHandler(InvalidJobStateException.class)
    @ResponseStatus(HttpStatus.CONFLICT)
    public ProblemDetail handleInvalidJobState(InvalidJobStateException ex,
                                               HttpServletRequest request) {
        ProblemDetail pd = ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, ex.getMessage());
        pd.setTitle("Invalid Job State");
        pd.setInstance(URI.create(request.getRequestURI()));
        pd.setProperty("jobId", ex.getJobId());
        pd.setProperty("currentStatus", ex.getCurrentStatus());
        pd.setProperty("timestamp", Instant.now());
        return pd;
    }

    /**
     * Catches {@link IllegalStateException} thrown by domain guard methods (e.g.
     * {@code job.cancel()} called on a non-QUEUED job). Mapped to 409 because the
     * state conflict is the caller's fault, not a server error.
     */
    @ExceptionHandler(IllegalStateException.class)
    @ResponseStatus(HttpStatus.CONFLICT)
    public ProblemDetail handleIllegalState(IllegalStateException ex,
                                            HttpServletRequest request) {
        ProblemDetail pd = ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, ex.getMessage());
        pd.setTitle("Illegal State Transition");
        pd.setInstance(URI.create(request.getRequestURI()));
        pd.setProperty("timestamp", Instant.now());
        return pd;
    }

    // ── 400 Bad Request ───────────────────────────────────────────────────────

    /**
     * Handles Bean Validation failures from {@code @Valid} on request bodies.
     * Collects all field errors into a {@code violations} map for the caller.
     */
    @ExceptionHandler(MethodArgumentNotValidException.class)
    @ResponseStatus(HttpStatus.BAD_REQUEST)
    public ProblemDetail handleValidationErrors(MethodArgumentNotValidException ex,
                                                HttpServletRequest request) {
        Map<String, String> violations = ex.getBindingResult().getFieldErrors().stream()
                .collect(Collectors.toMap(
                        FieldError::getField,
                        fe -> fe.getDefaultMessage() != null ? fe.getDefaultMessage() : "invalid",
                        (a, b) -> a));   // keep first message on duplicate field

        ProblemDetail pd = ProblemDetail.forStatusAndDetail(
                HttpStatus.BAD_REQUEST, "Request validation failed");
        pd.setTitle("Validation Error");
        pd.setInstance(URI.create(request.getRequestURI()));
        pd.setProperty("violations", violations);
        pd.setProperty("timestamp", Instant.now());
        return pd;
    }

    // ── 503 Service Unavailable ───────────────────────────────────────────────

    /**
     * Kafka is unavailable. The job has been persisted as {@code FAILED} in the DB;
     * the caller can retry by polling for status or hitting the requeue endpoint.
     */
    @ExceptionHandler(KafkaPublishException.class)
    @ResponseStatus(HttpStatus.SERVICE_UNAVAILABLE)
    public ProblemDetail handleKafkaPublishFailure(KafkaPublishException ex,
                                                   HttpServletRequest request) {
        log.error("Kafka publish failure for job [{}]", ex.getJobId(), ex);
        ProblemDetail pd = ProblemDetail.forStatusAndDetail(
                HttpStatus.SERVICE_UNAVAILABLE, ex.getMessage());
        pd.setTitle("Kafka Publish Failed");
        pd.setInstance(URI.create(request.getRequestURI()));
        pd.setProperty("jobId", ex.getJobId());
        pd.setProperty("timestamp", Instant.now());
        return pd;
    }

    // ── 500 Internal Server Error ─────────────────────────────────────────────

    @ExceptionHandler(Exception.class)
    @ResponseStatus(HttpStatus.INTERNAL_SERVER_ERROR)
    public ProblemDetail handleUnexpected(Exception ex, HttpServletRequest request) {
        log.error("Unhandled exception on [{}]", request.getRequestURI(), ex);
        ProblemDetail pd = ProblemDetail.forStatusAndDetail(
                HttpStatus.INTERNAL_SERVER_ERROR, "An unexpected error occurred");
        pd.setTitle("Internal Server Error");
        pd.setInstance(URI.create(request.getRequestURI()));
        pd.setProperty("timestamp", Instant.now());
        return pd;
    }
}
