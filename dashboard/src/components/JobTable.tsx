import { useEffect, useState } from 'react';
import { useQueryClient } from '@tanstack/react-query';
import { ChevronLeft, ChevronRight, Loader2, XCircle } from 'lucide-react';
import { cancelJob, extractErrorMessage } from '../api/jobsApi';
import type { Job, JobFilters, JobPriority, JobStatus } from '../api/types';
import { useJobs } from '../hooks/useJobs';
import { useToast } from './Toast';
import { StatusBadge } from './StatusBadge';
import { PriorityBadge } from './PriorityBadge';
import styles from './JobTable.module.css';

interface Props {
  onSelectJob: (id: string) => void;
}

const STATUS_OPTIONS: JobStatus[] = ['QUEUED', 'IN_PROGRESS', 'COMPLETED', 'FAILED', 'DEAD'];
const PRIORITY_OPTIONS: JobPriority[] = ['HIGH', 'MEDIUM', 'LOW'];

export function JobTable({ onSelectJob }: Props) {
  const [filters, setFilters] = useState<JobFilters>({});
  const [page, setPage] = useState(0);
  const { data, isError, error, isFetching } = useJobs(filters, page);
  const { showToast } = useToast();
  const queryClient = useQueryClient();

  // Reset to page 0 when filters change
  useEffect(() => { setPage(0); }, [filters]);

  useEffect(() => {
    if (isError) showToast({ type: 'error', message: extractErrorMessage(error) });
  }, [isError, error, showToast]);

  const handleCancel = async (e: React.MouseEvent, jobId: string) => {
    e.stopPropagation();
    try {
      await cancelJob(jobId);
      showToast({ type: 'success', message: 'Job cancelled' });
      queryClient.invalidateQueries({ queryKey: ['jobs'] });
    } catch (err) {
      showToast({ type: 'error', message: extractErrorMessage(err) });
    }
  };

  const jobs = data?.content ?? [];
  const totalPages = data?.totalPages ?? 1;

  return (
    <div className={styles.wrapper}>
      {/* Filter bar */}
      <div className={styles.filterBar}>
        <select
          value={filters.status ?? ''}
          onChange={(e) => setFilters((f) => ({ ...f, status: (e.target.value as JobStatus) || undefined }))}
          className={styles.select}
        >
          <option value="">All statuses</option>
          {STATUS_OPTIONS.map((s) => <option key={s} value={s}>{s}</option>)}
        </select>

        <select
          value={(filters as { priority?: string }).priority ?? ''}
          onChange={(e) => setFilters((f) => ({ ...f, priority: (e.target.value as JobPriority) || undefined } as JobFilters))}
          className={styles.select}
        >
          <option value="">All priorities</option>
          {PRIORITY_OPTIONS.map((p) => <option key={p} value={p}>{p}</option>)}
        </select>

        <input
          type="text"
          placeholder="Filter by job type…"
          value={filters.jobType ?? ''}
          onChange={(e) => setFilters((f) => ({ ...f, jobType: e.target.value || undefined }))}
          className={styles.input}
        />

        {(filters.status || filters.jobType || (filters as { priority?: string }).priority) && (
          <button className={styles.clearBtn} onClick={() => setFilters({})}>
            <XCircle size={14} /> Clear filters
          </button>
        )}

        {isFetching && <Loader2 size={16} className={styles.spinner} />}
      </div>

      {/* Table */}
      <div className={styles.tableWrapper}>
        <table className={styles.table}>
          <thead>
            <tr>
              <th>ID</th>
              <th>Type</th>
              <th>Priority</th>
              <th>Status</th>
              <th>Attempts</th>
              <th>Created</th>
              <th>Updated</th>
              <th>Actions</th>
            </tr>
          </thead>
          <tbody>
            {jobs.length === 0 ? (
              <tr>
                <td colSpan={8} className={styles.empty}>No jobs found</td>
              </tr>
            ) : (
              jobs.map((job) => (
                <tr key={job.id} onClick={() => onSelectJob(job.id)} className={styles.row}>
                  <td><code className={styles.jobId}>{job.id.slice(0, 8)}</code></td>
                  <td>{job.jobType}</td>
                  <td><PriorityBadge priority={job.priority} /></td>
                  <td><StatusBadge status={job.status} /></td>
                  <td className={styles.center}>{job.retryCount}/{job.maxRetries}</td>
                  <td className={styles.ts}>{fmtDate(job.createdAt)}</td>
                  <td className={styles.ts}>{fmtDate(job.updatedAt)}</td>
                  <td onClick={(e) => e.stopPropagation()}>
                    {job.status === 'QUEUED' && (
                      <button
                        className={styles.cancelBtn}
                        onClick={(e) => handleCancel(e, job.id)}
                      >
                        Cancel
                      </button>
                    )}
                  </td>
                </tr>
              ))
            )}
          </tbody>
        </table>
      </div>

      {/* Pagination */}
      <div className={styles.pagination}>
        <button
          className={styles.pageBtn}
          disabled={page === 0}
          onClick={() => setPage((p) => p - 1)}
        >
          <ChevronLeft size={16} /> Prev
        </button>
        <span className={styles.pageInfo}>
          Page {page + 1} of {Math.max(totalPages, 1)}
          &ensp;·&ensp;{data?.totalElements ?? 0} jobs
        </span>
        <button
          className={styles.pageBtn}
          disabled={data?.last ?? true}
          onClick={() => setPage((p) => p + 1)}
        >
          Next <ChevronRight size={16} />
        </button>
      </div>
    </div>
  );
}

function fmtDate(iso: string): string {
  return new Date(iso).toLocaleString(undefined, {
    month: 'short', day: 'numeric',
    hour: '2-digit', minute: '2-digit', second: '2-digit',
  });
}
