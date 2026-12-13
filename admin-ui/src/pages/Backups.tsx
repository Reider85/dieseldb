import { useCallback, useEffect, useState } from 'react';
import { getBackupStatus, startBackup, type BackupStatus } from '../lib/api';

const IDLE: BackupStatus = {
  status: 'IDLE',
  progress: null,
  backupDir: null,
  startedAt: null,
  finishedAt: null,
  steps: [],
};

export default function Backups() {
  const [status, setStatus] = useState<BackupStatus>(IDLE);
  const [dir, setDir] = useState('');
  const [error, setError] = useState<string | null>(null);

  const refresh = useCallback(() => {
    getBackupStatus().then(setStatus).catch((cause: Error) => setError(cause.message));
  }, []);

  useEffect(() => {
    refresh();
    const timer = window.setInterval(refresh, 1000);
    return () => window.clearInterval(timer);
  }, [refresh]);

  const backupNow = () => {
    setError(null);
    startBackup(dir || undefined)
      .then(setStatus)
      .catch((cause: Error) => setError(cause.message));
  };

  return (
    <section>
      <h1>Backups</h1>
      {error && <p className="error">{error}</p>}
      <div className="admin-form">
        <input placeholder="Backup directory (optional)" value={dir} onChange={(event) => setDir(event.target.value)} />
        <button type="button" onClick={backupNow} disabled={status.status === 'RUNNING'}>
          Backup now
        </button>
      </div>
      <p className={`status status-${status.status.toLowerCase()}`}>
        Status: {status.status} {status.progress && <span>— {status.progress}</span>}
      </p>
      {status.error && <p className="error">{status.error}</p>}
      <dl className="meta-list">
        <dt>Directory</dt><dd>{status.backupDir || '—'}</dd>
        <dt>Started</dt><dd>{status.startedAt || '—'}</dd>
        <dt>Finished</dt><dd>{status.finishedAt || '—'}</dd>
      </dl>
      <h2>Progress</h2>
      <ol className="progress-steps">
        {status.steps.map((step) => <li key={step}>{step}</li>)}
      </ol>
      {status.steps.length === 0 && <p>No backup started yet.</p>}
    </section>
  );
}
