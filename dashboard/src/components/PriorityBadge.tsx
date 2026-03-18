import clsx from 'clsx';
import type { JobPriority } from '../api/types';
import styles from './PriorityBadge.module.css';

interface Props {
  priority: JobPriority;
}

export function PriorityBadge({ priority }: Props) {
  return (
    <span className={clsx(styles.badge, styles[priority.toLowerCase()])}>
      {priority}
    </span>
  );
}
