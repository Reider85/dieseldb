import { useEffect, useState } from 'react';
import { getTraces, type TraceEntry } from '../lib/api';

export default function Traces() {
  const [traces, setTraces] = useState<TraceEntry[]>([]);
  const [selected, setSelected] = useState<TraceEntry | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let active = true;
    const refresh = () => {
      getTraces()
        .then((body) => { if (active) { setTraces(body.traces); } })
        .catch((cause: Error) => { if (active) { setError(cause.message); } });
    };
    refresh();
    const timer = window.setInterval(refresh, 2000);
    return () => {
      active = false;
      window.clearInterval(timer);
    };
  }, []);

  return (
    <section>
      <h1>Traces</h1>
      <p className="hint">Recent request traces correlated by MDC trace id (lightweight viewer).</p>
      {error && <p className="error">{error}</p>}
      <table className="data-table">
        <thead><tr><th>Trace ID</th><th>Method</th><th>Path</th><th>Status</th><th>Duration</th></tr></thead>
        <tbody>
          {traces.map((trace) => (
            <tr key={`${trace.traceId}-${trace.timestamp}`} onClick={() => setSelected(trace)}>
              <td><code>{trace.traceId}</code></td>
              <td>{trace.method}</td>
              <td>{trace.path}</td>
              <td>{trace.status}</td>
              <td>{trace.durationMs.toFixed(1)} ms</td>
            </tr>
          ))}
        </tbody>
      </table>
      {selected && (
        <div className="trace-detail">
          <h2>{selected.method} {selected.path}</h2>
          <dl className="meta-list">
            <dt>Trace ID</dt><dd><code>{selected.traceId}</code></dd>
            <dt>Status</dt><dd>{selected.status}</dd>
            <dt>Duration</dt><dd>{selected.durationMs.toFixed(1)} ms</dd>
            <dt>Timestamp</dt><dd>{selected.timestamp}</dd>
          </dl>
        </div>
      )}
      {traces.length === 0 && <p>No traces recorded yet.</p>}
    </section>
  );
}
