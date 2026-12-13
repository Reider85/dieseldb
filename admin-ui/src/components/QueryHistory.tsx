import type { HistoryEntry } from '../lib/api';

export default function QueryHistory({
  entries,
  onRerun,
}: {
  entries: HistoryEntry[];
  onRerun: (sql: string) => void;
}) {
  if (entries.length === 0) {
    return <p className="query-status">No queries yet.</p>;
  }
  return (
    <ul className="history-list">
      {entries.map((entry, index) => (
        <li key={index} className="history-entry">
          <code className="history-sql">{entry.sql}</code>
          <span className="history-meta">
            {entry.type} · {entry.status} · {entry.rowCount} rows · {entry.durationMs.toFixed(1)} ms · {entry.timestamp}
          </span>
          <button type="button" onClick={() => onRerun(entry.sql)}>Re-run</button>
        </li>
      ))}
    </ul>
  );
}
