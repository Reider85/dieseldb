import { useEffect, useState } from 'react';
import { getReplication, type ReplicationStatus } from '../lib/api';

export default function Replication() {
  const [status, setStatus] = useState<ReplicationStatus | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let active = true;
    const refresh = () => {
      getReplication()
        .then((body) => { if (active) { setStatus(body); } })
        .catch((cause: Error) => { if (active) { setError(cause.message); } });
    };
    refresh();
    const timer = window.setInterval(refresh, 2000);
    return () => {
      active = false;
      window.clearInterval(timer);
    };
  }, []);

  if (error) {
    return <p className="error">{error}</p>;
  }
  if (!status) {
    return <p>Loading replication status…</p>;
  }

  return (
    <section>
      <h1>Replication monitor</h1>
      <p className={`status status-${status.connected ? 'running' : 'idle'}`}>
        Node role: <strong>{status.role}</strong> — {status.connected ? 'connected' : 'disconnected'}
      </p>
      <table className="data-table">
        <thead><tr><th>Metric</th><th>Value</th></tr></thead>
        <tbody>
          <tr><td>Sync mode</td><td>{status.syncMode}</td></tr>
          <tr><td>Lag (ms)</td><td>{status.lagMs}</td></tr>
          <tr><td>Lag (bytes)</td><td>{status.lagBytes}</td></tr>
          <tr><td>Applied LSN</td><td>{status.appliedLsn}</td></tr>
          <tr><td>Received entries</td><td>{status.receivedEntries}</td></tr>
        </tbody>
      </table>
    </section>
  );
}
