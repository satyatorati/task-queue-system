import { useState } from 'react';
import { useQueryClient } from '@tanstack/react-query';
import { Loader2, CheckCircle } from 'lucide-react';
import { submitJob, extractErrorMessage } from '../api/jobsApi';
import type { JobPriority, JobResponse } from '../api/types';
import { useToast } from './Toast';
import { StatusBadge } from './StatusBadge';
import styles from './SubmitJobForm.module.css';

const DEFAULT_PAYLOAD = '{\n  \n}';

export function SubmitJobForm() {
  const [jobType, setJobType]           = useState('');
  const [priority, setPriority]         = useState<JobPriority>('MEDIUM');
  const [maxRetries, setMaxRetries]     = useState(3);
  const [correlationId, setCorrelId]    = useState('');
  const [payload, setPayload]           = useState(DEFAULT_PAYLOAD);
  const [payloadError, setPayloadError] = useState('');
  const [submitting, setSubmitting]     = useState(false);
  const [submitted, setSubmitted]       = useState<JobResponse | null>(null);

  const { showToast } = useToast();
  const queryClient = useQueryClient();

  const validatePayload = (val: string): boolean => {
    try { JSON.parse(val); setPayloadError(''); return true; }
    catch (e) { setPayloadError('Invalid JSON: ' + (e as Error).message); return false; }
  };

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!validatePayload(payload)) return;

    setSubmitting(true);
    setSubmitted(null);
    try {
      const result = await submitJob({
        jobType,
        payload,
        priority,
        maxRetries,
        correlationId: correlationId || undefined,
      });
      setSubmitted(result);
      showToast({ type: 'success', message: `Job submitted — ${result.id.slice(0, 8)}` });
      queryClient.invalidateQueries({ queryKey: ['jobs'] });
      // Reset form
      setJobType('');
      setPayload(DEFAULT_PAYLOAD);
      setCorrelId('');
    } catch (err) {
      showToast({ type: 'error', message: extractErrorMessage(err) });
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <div className={styles.wrapper}>
      <h2 className={styles.heading}>Submit a New Job</h2>

      <form onSubmit={handleSubmit} className={styles.form} noValidate>
        <div className={styles.row}>
          <label className={styles.label} htmlFor="jobType">Job Type *</label>
          <input
            id="jobType"
            className={styles.input}
            value={jobType}
            onChange={(e) => setJobType(e.target.value)}
            placeholder="e.g. EMAIL_SEND, DATA_SYNC"
            required
          />
        </div>

        <div className={styles.row}>
          <label className={styles.label} htmlFor="priority">Priority</label>
          <select
            id="priority"
            className={styles.select}
            value={priority}
            onChange={(e) => setPriority(e.target.value as JobPriority)}
          >
            <option value="HIGH">HIGH</option>
            <option value="MEDIUM">MEDIUM</option>
            <option value="LOW">LOW</option>
          </select>
        </div>

        <div className={styles.row}>
          <label className={styles.label} htmlFor="maxRetries">Max Retries</label>
          <input
            id="maxRetries"
            type="number"
            className={styles.input}
            value={maxRetries}
            min={0}
            max={10}
            onChange={(e) => setMaxRetries(Number(e.target.value))}
          />
        </div>

        <div className={styles.row}>
          <label className={styles.label} htmlFor="correlId">Correlation ID</label>
          <input
            id="correlId"
            className={styles.input}
            value={correlationId}
            onChange={(e) => setCorrelId(e.target.value)}
            placeholder="Optional — for distributed tracing"
          />
        </div>

        <div className={styles.row}>
          <label className={styles.label} htmlFor="payload">
            Payload (JSON) *
          </label>
          <div className={styles.payloadWrap}>
            <textarea
              id="payload"
              className={`${styles.textarea} ${payloadError ? styles.invalid : ''}`}
              value={payload}
              rows={8}
              onChange={(e) => { setPayload(e.target.value); validatePayload(e.target.value); }}
              spellCheck={false}
            />
            {payloadError && <p className={styles.fieldError}>{payloadError}</p>}
          </div>
        </div>

        <div className={styles.actions}>
          <button
            type="submit"
            className={styles.submitBtn}
            disabled={submitting || !jobType.trim()}
          >
            {submitting
              ? <><Loader2 size={15} className={styles.spinner} /> Submitting…</>
              : 'Submit Job'}
          </button>
        </div>
      </form>

      {submitted && (
        <div className={styles.successCard}>
          <CheckCircle size={18} className={styles.successIcon} />
          <div>
            <p className={styles.successTitle}>Job accepted</p>
            <p className={styles.successId}>
              ID: <code>{submitted.id}</code>
              &ensp;<StatusBadge status={submitted.status} />
            </p>
          </div>
        </div>
      )}
    </div>
  );
}
