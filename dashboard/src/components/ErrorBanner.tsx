import { AlertCircle, X } from 'lucide-react';
import { useState } from 'react';
import styles from './ErrorBanner.module.css';

interface Props {
  message: string;
}

export function ErrorBanner({ message }: Props) {
  const [dismissed, setDismissed] = useState(false);
  if (dismissed) return null;

  return (
    <div className={styles.banner} role="alert">
      <AlertCircle size={16} />
      <span>{message}</span>
      <button className={styles.close} onClick={() => setDismissed(true)} aria-label="Dismiss">
        <X size={14} />
      </button>
    </div>
  );
}
