import { useState } from 'react';
import * as Tabs from '@radix-ui/react-tabs';
import { Activity, Send, Skull, BarChart2 } from 'lucide-react';
import { JobTable } from './components/JobTable';
import { JobDrawer } from './components/JobDrawer';
import { SubmitJobForm } from './components/SubmitJobForm';
import { DlqTable } from './components/DlqTable';
import { MetricsView } from './components/MetricsView';
import styles from './App.module.css';

export default function App() {
  const [selectedJobId, setSelectedJobId] = useState<string | null>(null);

  return (
    <div className={styles.app}>
      {/* Header */}
      <header className={styles.header}>
        <div className={styles.logo}>
          <Activity size={20} />
          <span>Task Queue Dashboard</span>
        </div>
        <span className={styles.env}>local</span>
      </header>

      {/* Main content */}
      <main className={styles.main}>
        <Tabs.Root defaultValue="queue" className={styles.tabs}>
          <Tabs.List className={styles.tabList} aria-label="Dashboard sections">
            <Tabs.Trigger value="queue" className={styles.trigger}>
              <Activity size={14} /> Live Queue
            </Tabs.Trigger>
            <Tabs.Trigger value="submit" className={styles.trigger}>
              <Send size={14} /> Submit Job
            </Tabs.Trigger>
            <Tabs.Trigger value="dlq" className={styles.trigger}>
              <Skull size={14} /> Dead Letter Queue
            </Tabs.Trigger>
            <Tabs.Trigger value="metrics" className={styles.trigger}>
              <BarChart2 size={14} /> Metrics
            </Tabs.Trigger>
          </Tabs.List>

          <Tabs.Content value="queue" className={styles.content}>
            <JobTable onSelectJob={setSelectedJobId} />
          </Tabs.Content>

          <Tabs.Content value="submit" className={styles.content}>
            <SubmitJobForm />
          </Tabs.Content>

          <Tabs.Content value="dlq" className={styles.content}>
            <DlqTable onSelectJob={setSelectedJobId} />
          </Tabs.Content>

          <Tabs.Content value="metrics" className={styles.content}>
            <MetricsView />
          </Tabs.Content>
        </Tabs.Root>
      </main>

      {/* Job detail drawer — shared across tabs */}
      <JobDrawer
        jobId={selectedJobId}
        onClose={() => setSelectedJobId(null)}
      />
    </div>
  );
}
