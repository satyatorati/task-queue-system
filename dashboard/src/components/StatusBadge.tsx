import clsx from 'clsx';
import type { JobStatus } from '../api/types';
import styles from './StatusBadge.module.css';

interface Props {
  status: JobStatus;
}

export function StatusBadge({ status }: Props) {
  return (
    <span className={clsx(styles.badge, styles[status.toLowerCase()])}>
      {status.replace('_', ' ')}
    </span>
  );
}
