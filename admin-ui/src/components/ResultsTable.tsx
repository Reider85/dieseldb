import { useState } from 'react';
import type { QueryResult } from '../lib/api';

const PAGE_SIZE = 20;

function formatValue(value: unknown): string {
  if (value === null || value === undefined) {
    return 'NULL';
  }
  if (typeof value === 'object') {
    return JSON.stringify(value);
  }
  return String(value);
}

export default function ResultsTable({ result }: { result: QueryResult }) {
  const [page, setPage] = useState(0);
  const pageCount = Math.max(1, Math.ceil(result.rows.length / PAGE_SIZE));
  const current = Math.min(page, pageCount - 1);
  const visible = result.rows.slice(current * PAGE_SIZE, (current + 1) * PAGE_SIZE);

  if (result.status === 'ok') {
    return <p className="query-status">Statement executed successfully.</p>;
  }

  return (
    <div className="results">
      <p className="results-meta">
        {result.rowCount} row(s) in {result.durationMs.toFixed(1)} ms
      </p>
      <div className="table-scroll">
        <table>
          <thead>
            <tr>{result.columns.map((column, index) => <th key={index}>{column}</th>)}</tr>
          </thead>
          <tbody>
            {visible.map((row, rowIndex) => (
              <tr key={rowIndex}>
                {result.columns.map((_, columnIndex) => (
                  <td key={columnIndex}>{formatValue(row[columnIndex])}</td>
                ))}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      <div className="pagination">
        <button type="button" disabled={current === 0} onClick={() => setPage(current - 1)}>
          Previous
        </button>
        <span>Page {current + 1} of {pageCount}</span>
        <button type="button" disabled={current >= pageCount - 1} onClick={() => setPage(current + 1)}>
          Next
        </button>
      </div>
    </div>
  );
}
