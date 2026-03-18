package com.satya.taskqueue.worker.repository;

import com.satya.taskqueue.core.domain.Job;
import com.satya.taskqueue.core.domain.JobStatus;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Worker-service read/write access to the shared {@code jobs} table.
 *
 * <p>The worker does NOT run Flyway migrations — schema ownership stays
 * with {@code scheduler-service}. This repository is write-heavy:
 * workers update job status on every state transition.
 */
public interface JobRepository extends JpaRepository<Job, UUID> {

    /**
     * Finds jobs that have been IN_PROGRESS longer than expected, indicating
     * the worker that claimed them crashed before completing.
     *
     * <p>Used by {@code RetryScheduler} as a safety net to reclaim stuck jobs.
     * The {@code updatedAt} threshold is {@code now() - stuckThreshold}.
     *
     * @param updatedBefore only return jobs whose {@code updatedAt} is before this instant
     * @param pageable      limit results to avoid overloading the retry queue
     */
    @Query("SELECT j FROM Job j WHERE j.status = 'IN_PROGRESS' AND j.updatedAt < :updatedBefore")
    List<Job> findStuckJobs(@Param("updatedBefore") Instant updatedBefore, Pageable pageable);

    /**
     * Finds FAILED jobs whose {@code nextRetryAt} has passed and are ready
     * to be re-enqueued.
     *
     * @param now    current time — jobs with {@code nextRetryAt <= now} are returned
     * @param pageable limit batch size
     */
    @Query("SELECT j FROM Job j WHERE j.status = :status AND j.nextRetryAt <= :now")
    List<Job> findJobsDueForRetry(
            @Param("status") JobStatus status,
            @Param("now") Instant now,
            Pageable pageable);
}
