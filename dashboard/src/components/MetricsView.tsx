import {
  BarChart, Bar, XAxis, YAxis, CartesianGrid,
  Tooltip, ResponsiveContainer, Cell,
} from 'recharts';
import { useJobs } from '../hooks/useJobs';
import type { Job, JobStatus } from '../api/types';
import styles from './MetricsView.module.css';

// ── Colours per status ────────────────────────────────────────────────────

const STATUS_COLORS: Record<JobStatus, string> = {
  QUEUED:      '#3b82f6',
  IN_PROGRESS: '#f59e0b',
  COMPLETED:   '#10b981',
  FAILED:      '#ef4444',
  DEAD:        '#9ca3af',
};

// ── Sample data shown when there are no real jobs ─────────────────────────

const SAMPLE_STATUS_DATA = [
  { label: 'QUEUED',      count: 14 },
  { label: 'IN_PROGRESS', count:  5 },
  { label: 'COMPLETED',   count: 73 },
  { label: 'FAILED',      count:  8 },
  { label: 'DEAD',        count:  3 },
];

const SAMPLE_TYPE_DATA = [
  { label: 'EMAIL_SEND',       count: 42 },
  { label: 'DATA_SYNC',        count: 29 },
  { label: 'REPORT_GENERATE',  count: 18 },
  { label: 'NOTIFICATION',     count: 11 },
  { label: 'INVOICE_BUILD',    count:  3 },
];

// ── Derived metrics ───────────────────────────────────────────────────────

function deriveStatusData(jobs: Job[]) {
  const counts: Record<string, number> = {};
  for (const j of jobs) counts[j.status] = (counts[j.status] ?? 0) + 1;
  return (Object.keys(STATUS_COLORS) as JobStatus[]).map((s) => ({
    label: s, count: counts[s] ?? 0,
  }));
}

function deriveTypeData(jobs: Job[]) {
  const counts: Record<string, number> = {};
  for (const j of jobs) counts[j.jobType] = (counts[j.jobType] ?? 0) + 1;
  return Object.entries(counts)
    .map(([label, count]) => ({ label, count }))
    .sort((a, b) => b.count - a.count)
    .slice(0, 8);
}

// ── Component ─────────────────────────────────────────────────────────────

export function MetricsView() {
  // Fetch a large page to get representative counts
  const { data } = useJobs({}, 0);
  const jobs = data?.content ?? [];
  const usingSample = jobs.length === 0;

  const statusData = usingSample ? SAMPLE_STATUS_DATA : deriveStatusData(jobs);
  const typeData   = usingSample ? SAMPLE_TYPE_DATA   : deriveTypeData(jobs);

  const total       = jobs.reduce((n) => n + 1, 0) || (usingSample ? 103 : 0);
  const completed   = jobs.filter((j) => j.status === 'COMPLETED').length   || (usingSample ? 73  : 0);
  const failedDead  = jobs.filter((j) => j.status === 'FAILED' || j.status === 'DEAD').length || (usingSample ? 11 : 0);
  const inProgress  = jobs.filter((j) => j.status === 'IN_PROGRESS').length  || (usingSample ? 5   : 0);

  return (
    <div className={styles.wrapper}>
      <div className={styles.titleRow}>
        <h2 className={styles.heading}>Metrics</h2>
        {usingSample && (
          <span className={styles.sampleNote}>
            ⚠ No jobs in current page — showing sample data
          </span>
        )}
      </div>

      {/* Stat cards */}
      <div className={styles.cards}>
        <StatCard label="Total Jobs"       value={total}      color="#6366f1" />
        <StatCard label="Completed"         value={completed}  color="#10b981" />
        <StatCard label="Failed / Dead"     value={failedDead} color="#ef4444" />
        <StatCard label="In Progress"       value={inProgress} color="#f59e0b" />
      </div>

      {/* Charts */}
      <div className={styles.charts}>
        <div className={styles.chartCard}>
          <h3 className={styles.chartTitle}>Jobs by Status</h3>
          <ResponsiveContainer width="100%" height={220}>
            <BarChart data={statusData} margin={{ top: 4, right: 8, left: 0, bottom: 0 }}>
              <CartesianGrid strokeDasharray="3 3" stroke="#f0f0f0" />
              <XAxis dataKey="label" tick={{ fontSize: 11 }} />
              <YAxis tick={{ fontSize: 11 }} allowDecimals={false} />
              <Tooltip />
              <Bar dataKey="count" radius={[3, 3, 0, 0]}>
                {statusData.map((entry) => (
                  <Cell
                    key={entry.label}
                    fill={STATUS_COLORS[entry.label as JobStatus] ?? '#6b7280'}
                  />
                ))}
              </Bar>
            </BarChart>
          </ResponsiveContainer>
        </div>

        <div className={styles.chartCard}>
          <h3 className={styles.chartTitle}>Jobs by Type</h3>
          <ResponsiveContainer width="100%" height={220}>
            <BarChart data={typeData} margin={{ top: 4, right: 8, left: 0, bottom: 0 }}>
              <CartesianGrid strokeDasharray="3 3" stroke="#f0f0f0" />
              <XAxis dataKey="label" tick={{ fontSize: 10 }} />
              <YAxis tick={{ fontSize: 11 }} allowDecimals={false} />
              <Tooltip />
              <Bar dataKey="count" fill="#6366f1" radius={[3, 3, 0, 0]} />
            </BarChart>
          </ResponsiveContainer>
        </div>
      </div>
    </div>
  );
}

function StatCard({ label, value, color }: { label: string; value: number; color: string }) {
  return (
    <div className={styles.card} style={{ borderTopColor: color }}>
      <p className={styles.cardValue} style={{ color }}>{value.toLocaleString()}</p>
      <p className={styles.cardLabel}>{label}</p>
    </div>
  );
}
