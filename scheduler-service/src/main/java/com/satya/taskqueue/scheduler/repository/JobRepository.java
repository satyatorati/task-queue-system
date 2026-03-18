package com.satya.taskqueue.scheduler.repository;

import com.satya.taskqueue.core.domain.Job;
import com.satya.taskqueue.core.domain.JobStatus;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.util.Optional;
import java.util.UUID;

@Repository
public interface JobRepository extends JpaRepository<Job, UUID> {

    Optional<Job> findByIdempotencyKey(String idempotencyKey);

    /**
     * Paginated list with optional filters. Both parameters are nullable:
     * passing {@code null} for either omits that filter clause entirely.
     * This avoids multiple derived-query method variants.
     */
    @Query("""
            SELECT j FROM Job j
            WHERE (:status IS NULL OR j.status = :status)
              AND (:jobType IS NULL OR j.jobType = :jobType)
            ORDER BY j.createdAt DESC
            """)
    Page<Job> findByFilters(
            @Param("status") JobStatus status,
            @Param("jobType") String jobType,
            Pageable pageable);

    /** Dedicated DLQ query — kept separate for clarity and potential future indexing. */
    Page<Job> findByStatusOrderByCreatedAtDesc(JobStatus status, Pageable pageable);
}
