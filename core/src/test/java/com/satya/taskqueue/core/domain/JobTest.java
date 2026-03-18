package com.satya.taskqueue.core.domain;

import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.*;

/**
 * Unit tests for the {@link Job} aggregate root.
 *
 * <p>These are pure domain tests — no Spring context, no database.
 * They run in milliseconds and form the first safety net in CI.
 */
class JobTest {

    // ── Helpers ──────────────────────────────────────────────────────────────

    private Job newJob(int maxRetries) {
        return Job.create("idem-key-1", "EMAIL_SEND", "{\"to\":\"x@y.com\"}",
                JobPriority.HIGH, maxRetries, "corr-123", null);
    }

    // ── Creation ─────────────────────────────────────────────────────────────

    @Test
    void create_setsCorrectDefaults() {
        Job job = newJob(3);

        assertThat(job.getStatus()).isEqualTo(JobStatus.QUEUED);
        assertThat(job.getRetryCount()).isZero();
        assertThat(job.getPriority()).isEqualTo(JobPriority.HIGH);
        assertThat(job.getMaxRetries()).isEqualTo(3);
        assertThat(job.getCompletedAt()).isNull();
        assertThat(job.getLastError()).isNull();
    }

    @Test
    void create_nullPriority_defaultsToMedium() {
        Job job = Job.create("k2", "REPORT_GENERATE", "{}", null, 3, null, null);
        assertThat(job.getPriority()).isEqualTo(JobPriority.MEDIUM);
    }

    // ── Happy path: QUEUED → IN_PROGRESS → COMPLETED ─────────────────────────

    @Test
    void markInProgress_fromQueued_transitionsCorrectly() {
        Job job = newJob(3);
        job.markInProgress();
        assertThat(job.getStatus()).isEqualTo(JobStatus.IN_PROGRESS);
    }

    @Test
    void markCompleted_fromInProgress_setsCompletedAt() {
        Job job = newJob(3);
        job.markInProgress();
        job.markCompleted();

        assertThat(job.getStatus()).isEqualTo(JobStatus.COMPLETED);
        assertThat(job.getCompletedAt()).isNotNull();
    }

    // ── Retry path: IN_PROGRESS → FAILED → IN_PROGRESS → ... ────────────────

    @Test
    void recordAttemptFailure_belowMaxRetries_statusIsFailed() {
        Job job = newJob(3);
        job.markInProgress();
        job.recordAttemptFailure("SMTP connection timeout", Instant.now().plusSeconds(5));

        assertThat(job.getStatus()).isEqualTo(JobStatus.FAILED);
        assertThat(job.getRetryCount()).isEqualTo(1);
        assertThat(job.getLastError()).isEqualTo("SMTP connection timeout");
    }

    @Test
    void markInProgress_fromFailed_allowsRetry() {
        Job job = newJob(3);
        job.markInProgress();
        job.recordAttemptFailure("transient error", Instant.now().plusSeconds(5));

        // Retry: FAILED → IN_PROGRESS is a valid transition
        job.markInProgress();
        assertThat(job.getStatus()).isEqualTo(JobStatus.IN_PROGRESS);
    }

    // ── DLQ path: retries exhausted → DEAD ───────────────────────────────────

    @Test
    void recordAttemptFailure_exhaustsRetries_statusIsDead() {
        Job job = newJob(2);
        job.markInProgress();
        job.recordAttemptFailure("error 1", Instant.now().plusSeconds(5));
        assertThat(job.getStatus()).isEqualTo(JobStatus.FAILED);

        job.markInProgress();
        job.recordAttemptFailure("error 2", Instant.now().plusSeconds(5));
        assertThat(job.getStatus()).isEqualTo(JobStatus.DEAD);
        assertThat(job.getRetryCount()).isEqualTo(2);
    }

    @Test
    void recordAttemptFailure_withZeroMaxRetries_immediatelyDead() {
        Job job = newJob(0);
        job.markInProgress();
        job.recordAttemptFailure("fatal", Instant.now().plusSeconds(5));
        assertThat(job.getStatus()).isEqualTo(JobStatus.DEAD);
        assertThat(job.getRetryCount()).isEqualTo(1);
    }

    // ── DLQ requeue ──────────────────────────────────────────────────────────

    @Test
    void requeueFromDlq_resetsStateForFreshAttempt() {
        Job job = newJob(1);
        job.markInProgress();
        job.recordAttemptFailure("fatal error", Instant.now().plusSeconds(5));
        assertThat(job.getStatus()).isEqualTo(JobStatus.DEAD);

        job.requeueFromDlq();

        assertThat(job.getStatus()).isEqualTo(JobStatus.QUEUED);
        assertThat(job.getRetryCount()).isZero();
        assertThat(job.getLastError()).isNull();
    }

    // ── isRetriable ──────────────────────────────────────────────────────────

    @Test
    void isRetriable_trueWhenFailedAndBelowMax() {
        Job job = newJob(3);
        job.markInProgress();
        job.recordAttemptFailure("error", Instant.now().plusSeconds(5));
        assertThat(job.isRetriable()).isTrue();
    }

    @Test
    void isRetriable_falseWhenDead() {
        Job job = newJob(1);
        job.markInProgress();
        job.recordAttemptFailure("error", Instant.now().plusSeconds(5));
        assertThat(job.isRetriable()).isFalse();
    }

    @Test
    void isRetriable_falseWhenCompleted() {
        Job job = newJob(3);
        job.markInProgress();
        job.markCompleted();
        assertThat(job.isRetriable()).isFalse();
    }

    // ── Guard-rail: illegal state transitions ─────────────────────────────────

    @Test
    void markCompleted_fromQueued_throwsIllegalStateException() {
        Job job = newJob(3);
        // Must go through IN_PROGRESS first
        assertThatThrownBy(job::markCompleted)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("QUEUED");
    }

    @Test
    void markInProgress_fromCompleted_throwsIllegalStateException() {
        Job job = newJob(3);
        job.markInProgress();
        job.markCompleted();

        assertThatThrownBy(job::markInProgress)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("COMPLETED");
    }

    @Test
    void requeueFromDlq_fromQueued_throwsIllegalStateException() {
        Job job = newJob(3);
        // Can only requeue from DEAD
        assertThatThrownBy(job::requeueFromDlq)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("QUEUED");
    }

    @Test
    void recordAttemptFailure_fromQueued_throwsIllegalStateException() {
        Job job = newJob(3);
        // Must be IN_PROGRESS before recording a failure
        assertThatThrownBy(() -> job.recordAttemptFailure("oops", Instant.now().plusSeconds(5)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("QUEUED");
    }

    // ── Equality ─────────────────────────────────────────────────────────────

    @Test
    void equality_twoUnpersistedJobs_notEqual() {
        // Both have null IDs — they must not be considered equal
        Job a = newJob(3);
        Job b = newJob(3);
        assertThat(a).isNotEqualTo(b);
    }
}
