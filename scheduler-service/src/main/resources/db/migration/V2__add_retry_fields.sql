-- V2: Add failure_reason and next_retry_at columns to support
--     the worker-service exponential-backoff retry handler.
--
-- failure_reason : permanent, human-readable reason set when a job is
--                  routed directly to DLQ (NonRetriableJobException).
--                  Kept separate from last_error so dashboards can surface
--                  "why this job will never be retried" at a glance.
--
-- next_retry_at  : earliest timestamp at which the RetryHandler may
--                  re-enqueue a FAILED job.  Computed as:
--                    now() + min(initialDelay * 2^retryCount, maxDelay)
--                  NULL for jobs that have never failed.
--
-- Both columns are nullable — existing rows need no backfill.

ALTER TABLE jobs
    ADD COLUMN IF NOT EXISTS failure_reason TEXT,
    ADD COLUMN IF NOT EXISTS next_retry_at  TIMESTAMPTZ;

-- Partial index to let RetryScheduler quickly find jobs
-- that are overdue for their next retry attempt.
CREATE INDEX IF NOT EXISTS idx_jobs_next_retry_at
    ON jobs (next_retry_at)
    WHERE status = 'FAILED' AND next_retry_at IS NOT NULL;
