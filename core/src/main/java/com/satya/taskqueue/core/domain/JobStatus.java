package com.satya.taskqueue.core.domain;

/**
 * Lifecycle states of a {@link Job}.
 *
 * <pre>
 *                    ┌─────────────────┐
 *   submit ──────►   │    QUEUED       │
 *                    └────────┬────────┘
 *                             │ worker picks up
 *                             ▼
 *                    ┌─────────────────┐
 *                    │  IN_PROGRESS    │
 *                    └──┬──────────┬───┘
 *                       │ success  │ failure
 *                       ▼          ▼
 *               ┌───────────┐  ┌─────────┐
 *               │ COMPLETED │  │ FAILED  │──► retries remaining
 *               └───────────┘  └────┬────┘       │
 *                                   │             └──► back to QUEUED
 *                                   │ retries exhausted
 *                                   ▼
 *                              ┌─────────┐
 *                              │  DEAD   │──► DLQ topic / manual replay
 *                              └─────────┘
 * </pre>
 *
 * State transitions are enforced in {@link Job} domain methods.
 */
public enum JobStatus {

    /**
     * Job has been accepted and published to the appropriate Kafka priority topic.
     * Waiting to be picked up by a worker consumer.
     */
    QUEUED,

    /**
     * A worker has consumed the Kafka event and is currently executing the job.
     * Only one worker holds this state at a time (enforced by optimistic locking).
     */
    IN_PROGRESS,

    /**
     * Job execution finished successfully.
     * Terminal state — no further transitions.
     */
    COMPLETED,

    /**
     * Job execution failed but retry count has not reached {@code maxRetries}.
     * The retry scheduler will re-enqueue the job with exponential backoff.
     */
    FAILED,

    /**
     * Job has exhausted all retries (retryCount >= maxRetries).
     * Routed to the {@code task.dlq} Kafka topic for inspection.
     * Can be manually requeued via the DLQ requeue REST endpoint.
     */
    DEAD
}
