package com.satya.taskqueue.core.domain;

/**
 * Routing priority for a {@link Job}.
 *
 * <p>Each priority maps to a dedicated Kafka topic with its own consumer group
 * and concurrency level, enabling weighted processing:
 *
 * <ul>
 *   <li>{@code HIGH}   → {@code task.high}   (6 partitions, 6 concurrent consumers)</li>
 *   <li>{@code MEDIUM} → {@code task.medium} (3 partitions, 3 concurrent consumers)</li>
 *   <li>{@code LOW}    → {@code task.low}    (1 partition,  1 concurrent consumer)</li>
 * </ul>
 *
 * <p>If a caller does not specify a priority, the system defaults to {@code MEDIUM}.
 */
public enum JobPriority {

    /** Highest routing priority. Reserved for time-sensitive, user-facing operations. */
    HIGH,

    /** Default priority. Suitable for most background tasks. */
    MEDIUM,

    /** Lowest priority. Used for bulk or non-urgent batch operations. */
    LOW
}
