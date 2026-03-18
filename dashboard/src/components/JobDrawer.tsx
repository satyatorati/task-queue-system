import { X, Loader2 } from 'lucide-react';
import { useEffect } from 'react';
import { extractErrorMessage } from '../api/jobsApi';
import { useJob } from '../hooks/useJob';
import { useToast } from './Toast';
import { StatusBadge } from './StatusBadge';
import { PriorityBadge } from './PriorityBadge';
import styles from './JobDrawer.module.css';

interface Props {
  jobId: string | null;
  onClose: () => void;
}

export function JobDrawer({ jobId, onClose }: Props) {
  const { data: job, isLoading, isError, error } = useJob(jobId);
  const { showToast } = useToast();
  const open = !!jobId;

  useEffect(() => {
    if (isError) showToast({ type: 'error', message: extractErrorMessage(error) });
  }, [isError, error, showToast]);

  // Close on Escape
  useEffect(() => {
    const handler = (e: KeyboardEvent) => { if (e.key === 'Escape') onClose(); };
    document.addEventListener('keydown', handler);
    return () => document.removeEventListener('keydown', handler);
  }, [onClose]);

  return (
    <>
      {open && <div className={styles.overlay} onClick={onClose} />}
      <aside className={`${styles.drawer} ${open ? styles.open : ''}`}>
        <div className={styles.header}>
          <h2 className={styles.title}>Job Detail</h2>
          <button className={styles.closeBtn} onClick={onClose} aria-label="Close">
            <X size={18} />
          </button>
        </div>

        <div className={styles.body}>
          {isLoading && (
            <div className={styles.loading}>
              <Loader2 size={24} className={styles.spinner} /> Loading…
            </div>
          )}

          {job && (
            <dl className={styles.dl}>
              <Field label="ID">
                <code className={styles.mono}>{job.id}</code>
              </Field>
              <Field label="Status"><StatusBadge status={job.status} /></Field>
              <Field label="Priority"><PriorityBadge priority={job.priority} /></Field>
              <Field label="Job Type">{job.jobType}</Field>
              <Field label="Attempts">{job.retryCount} / {job.maxRetries}</Field>
              {job.correlationId && (
                <Field label="Correlation ID">
                  <code className={styles.mono}>{job.correlationId}</code>
                </Field>
              )}
              <Field label="Created">{fmtFull(job.createdAt)}</Field>
              <Field label="Updated">{fmtFull(job.updatedAt)}</Field>
              {job.completedAt && <Field label="Completed">{fmtFull(job.completedAt)}</Field>}
              {job.nextRetryAt && <Field label="Next Retry">{fmtFull(job.nextRetryAt)}</Field>}
              {job.lastError && (
                <Field label="Last Error">
                  <span className={styles.error}>{job.lastError}</span>
                </Field>
              )}
              {job.failureReason && (
                <Field label="Failure Reason">
                  <span className={styles.error}>{job.failureReason}</span>
                </Field>
              )}
              <Field label="Idempotency Key">
                <code className={styles.mono}>{job.idempotencyKey}</code>
              </Field>
              <Field label="Payload">
                <pre className={styles.payload}>{fmtJson(job.payload)}</pre>
              </Field>
            </dl>
          )}
        </div>
      </aside>
    </>
  );
}

function Field({ label, children }: { label: string; children: React.ReactNode }) {
  return (
    <>
      <dt>{label}</dt>
      <dd>{children}</dd>
    </>
  );
}

function fmtFull(iso: string): string {
  return new Date(iso).toLocaleString(undefined, {
    year: 'numeric', month: 'short', day: 'numeric',
    hour: '2-digit', minute: '2-digit', second: '2-digit',
  });
}

function fmtJson(raw: string): string {
  try { return JSON.stringify(JSON.parse(raw), null, 2); }
  catch { return raw; }
}
