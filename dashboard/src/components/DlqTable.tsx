import { useEffect, useState } from 'react';
import { useQueryClient } from '@tanstack/react-query';
import { ChevronLeft, ChevronRight, Loader2, RefreshCw } from 'lucide-react';
import { requeueJob, extractErrorMessage } from '../api/jobsApi';
import { useDlq } from '../hooks/useDlq';
import { useToast } from './Toast';
import { StatusBadge } from './StatusBadge';
import { PriorityBadge } from './PriorityBadge';
import styles from './DlqTable.module.css';

interface Props {
  onSelectJob: (id: string) => void;
}

export function DlqTable({ onSelectJob }: Props) {
  const [page, setPage] = useState(0);
  const { data, isError, error, isFetching } = useDlq(page);
  const { showToast } = useToast();
  const queryClient = useQueryClient();

  useEffect(() => {
    if (isError) showToast({ type: 'error', message: extractErrorMessage(error) });
  }, [isError, error, showToast]);

  const handleRequeue = async (e: React.MouseEvent, jobId: string) => {
    e.stopPropagation();
    try {
      await requeueJob(jobId);
      showToast({ type: 'success', message: 'Job re-queued' });
      queryClient.invalidateQueries({ queryKey: ['dlq'] });
      queryClient.invalidateQueries({ queryKey: ['jobs'] });
    } catch (err) {
      showToast({ type: 'error', message: extractErrorMessage(err) });
    }
  };

  const jobs = data?.content ?? [];
  const totalPages = data?.totalPages ?? 1;

  return (
    <div className={styles.wrapper}>
      <div className={styles.header}>
        <h2 className={styles.heading}>Dead Letter Queue</h2>
        {isFetching && <Loader2 size={16} className={styles.spinner} />}
      </div>

      <div className={styles.tableWrapper}>
        <table className={styles.table}>
          <thead>
            <tr>
              <th>ID</th>
              <th>Type</th>
              <th>Priority</th>
              <th>Status</th>
              <th>Attempts</th>
              <th>Failure Reason</th>
              <th>Updated</th>
              <th>Actions</th>
            </tr>
          </thead>
          <tbody>
            {jobs.length === 0 ? (
              <tr>
                <td colSpan={8} className={styles.empty}>No dead jobs 🎉</td>
              </tr>
            ) : (
              jobs.map((job) => (
                <tr key={job.id} onClick={() => onSelectJob(job.id)} className={styles.row}>
                  <td><code className={styles.jobId}>{job.id.slice(0, 8)}</code></td>
                  <td>{job.jobType}</td>
                  <td><PriorityBadge priority={job.priority} /></td>
                  <td><StatusBadge status={job.status} /></td>
                  <td className={styles.center}>{job.retryCount}/{job.maxRetries}</td>
                  <td className={styles.reason}>{job.failureReason ?? job.lastError ?? '—'}</td>
                  <td className={styles.ts}>{fmtDate(job.updatedAt)}</td>
                  <td onClick={(e) => e.stopPropagation()}>
                    <button
                      className={styles.requeueBtn}
                      onClick={(e) => handleRequeue(e, job.id)}
                      title="Re-enqueue this job"
                    >
                      <RefreshCw size={13} /> Requeue
                    </button>
                  </td>
                </tr>
              ))
            )}
          </tbody>
        </table>
      </div>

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
          &ensp;·&ensp;{data?.totalElements ?? 0} dead jobs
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
