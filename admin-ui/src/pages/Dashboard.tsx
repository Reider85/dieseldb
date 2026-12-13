import { useEffect, useState } from 'react';
import { getMetrics, Metrics } from '../lib/api';

export default function Dashboard() {
  const [metrics, setMetrics] = useState<Metrics | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let active = true;
    const poll = () => {
      getMetrics()
        .then((body) => {
          if (active) {
            setMetrics(body);
            setError(null);
          }
        })
        .catch((cause: Error) => {
          if (active) {
            setError(cause.message);
          }
        });
    };
    poll();
    const timer = window.setInterval(poll, 2000);
    return () => {
      active = false;
      window.clearInterval(timer);
    };
  }, []);

  if (error) {
    return <p className="error">Metrics unavailable: {error}</p>;
  }
  if (!metrics) {
    return <p>Loading metrics…</p>;
  }

  return (
    <section>
      <h1>Dashboard</h1>
      <div className="cards">
        <article className="card">
          <h2>Queries per second</h2>
          <p className="value">{metrics.qps.toFixed(2)}</p>
          <small>{metrics.queriesTotal} queries total</small>
        </article>
        <article className="card">
          <h2>Query latency</h2>
          <p className="value">{metrics.latency.p99Ms.toFixed(2)} ms</p>
          <small>p50 {metrics.latency.p50Ms.toFixed(2)} ms</small>
        </article>
        <article className="card">
          <h2>Active connections</h2>
          <p className="value">{Math.round(metrics.activeConnections)}</p>
          <small>uptime {metrics.uptimeSeconds} s</small>
        </article>
      </div>
    </section>
  );
}
