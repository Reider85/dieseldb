import { useCallback, useEffect, useState } from 'react';
import {
  ApiError,
  executeQuery,
  explainQuery,
  getHistory,
  getSuggestions,
  type ExplainResult,
  type HistoryEntry,
  type QueryResult,
} from '../lib/api';
import ResultsTable from '../components/ResultsTable';
import ExplainVisualizer from '../components/ExplainVisualizer';
import QueryHistory from '../components/QueryHistory';

const KEYWORDS = 'SELECT|FROM|WHERE|JOIN|INNER|LEFT|RIGHT|OUTER|FULL|CROSS|ON|GROUP|BY|HAVING|'
  + 'ORDER|ASC|DESC|LIMIT|OFFSET|AND|OR|NOT|NULL|IS|IN|BETWEEN|LIKE|EXPLAIN|ANALYZE|INSERT|INTO|'
  + 'VALUES|UPDATE|SET|DELETE|CREATE|TABLE|INDEX|UNIQUE|DROP|ALTER|WITH|AS|CASE|WHEN|THEN|ELSE|'
  + 'END|DISTINCT|COUNT|SUM|AVG|MIN|MAX|RETURNING|UNION|ALL|EXISTS|PRIMARY|KEY|FOREIGN|REFERENCES|'
  + 'DEFAULT|TRUE|FALSE|INT|LONG|STRING|BOOLEAN|DOUBLE|DECIMAL|DATE|UUID';
const TOKEN_PATTERN = new RegExp(`('(?:[^']|'')*')|\\b(${KEYWORDS})\\b`, 'gi');

function highlight(sql: string): string {
  const escaped = sql.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
  return escaped.replace(TOKEN_PATTERN, (match, quoted: string | undefined) =>
    quoted ? `<span class="sql-string">${match}</span>` : `<span class="sql-keyword">${match}</span>`);
}

function trailingToken(text: string): string {
  const match = text.match(/([A-Za-z_][A-Za-z0-9_.]*)$/);
  return match ? match[1] : '';
}

function messageOf(cause: unknown): string {
  return cause instanceof ApiError ? cause.message : String(cause);
}

export default function QueryEditor() {
  const [sql, setSql] = useState('SELECT * FROM USERS LIMIT 10');
  const [result, setResult] = useState<QueryResult | null>(null);
  const [plan, setPlan] = useState<ExplainResult | null>(null);
  const [history, setHistory] = useState<HistoryEntry[]>([]);
  const [suggestions, setSuggestions] = useState<string[]>([]);
  const [tab, setTab] = useState<'results' | 'plan' | 'history'>('results');
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  const refreshHistory = useCallback(async () => {
    try {
      const response = await getHistory();
      setHistory(response.entries);
    } catch {
      setHistory([]);
    }
  }, []);

  useEffect(() => {
    refreshHistory();
    getSuggestions()
      .then((data) => {
        const values: string[] = [...data.tables];
        for (const table of data.tables) {
          for (const column of data.columnsByTable[table] ?? []) {
            values.push(column, `${table}.${column}`);
          }
        }
        setSuggestions([...new Set(values)]);
      })
      .catch(() => undefined);
  }, [refreshHistory]);

  const run = useCallback(async (statement: string) => {
    setBusy(true);
    setError(null);
    try {
      const response = await executeQuery(statement);
      setResult(response);
      setPlan(null);
      setTab('results');
    } catch (cause) {
      setError(messageOf(cause));
      setResult(null);
      setPlan(null);
    } finally {
      setBusy(false);
      refreshHistory();
    }
  }, [refreshHistory]);

  const runExplain = useCallback(async (statement: string) => {
    setBusy(true);
    setError(null);
    try {
      const response = await explainQuery(statement);
      setPlan(response);
      setResult(null);
      setTab('plan');
    } catch (cause) {
      setError(messageOf(cause));
      setPlan(null);
      setResult(null);
    } finally {
      setBusy(false);
      refreshHistory();
    }
  }, [refreshHistory]);

  const token = trailingToken(sql);
  const matches = token.length >= 2
    ? suggestions.filter((value) => value.toUpperCase().startsWith(token.toUpperCase())).slice(0, 8)
    : [];

  return (
    <section className="query-editor">
      <h1>SQL Editor</h1>
      <div className="editor-wrap">
        <pre className="editor-highlight" aria-hidden="true"
          dangerouslySetInnerHTML={{ __html: `${highlight(sql)}\n` }} />
        <textarea
          className="editor-input"
          value={sql}
          onChange={(event) => setSql(event.target.value)}
          spellCheck={false}
          rows={10}
        />
        {matches.length > 0 && (
          <ul className="autocomplete">
            {matches.map((value) => (
              <li key={value}>
                <button type="button" onClick={() =>
                  setSql((current) => current.slice(0, current.length - token.length) + value)}>
                  {value}
                </button>
              </li>
            ))}
          </ul>
        )}
      </div>
      <div className="editor-actions">
        <button type="button" disabled={busy} onClick={() => run(sql)}>Run</button>
        <button type="button" disabled={busy} onClick={() => runExplain(sql)}>Explain</button>
        <small>Autocomplete: table and column names</small>
      </div>
      {error && <p className="error">{error}</p>}
      <div className="result-tabs">
        <button type="button" className={tab === 'results' ? 'active' : ''} onClick={() => setTab('results')}>Results</button>
        <button type="button" className={tab === 'plan' ? 'active' : ''} onClick={() => setTab('plan')}>Plan</button>
        <button type="button" className={tab === 'history' ? 'active' : ''} onClick={() => setTab('history')}>History</button>
      </div>
      <div className="result-panel">
        {tab === 'results' && (result
          ? <ResultsTable result={result} />
          : <p className="query-status">Run a query to see results.</p>)}
        {tab === 'plan' && (plan
          ? <ExplainVisualizer tree={plan.tree} />
          : <p className="query-status">Run EXPLAIN to see the plan.</p>)}
        {tab === 'history' && (
          <QueryHistory entries={history} onRerun={(statement) => { setSql(statement); run(statement); }} />
        )}
      </div>
    </section>
  );
}
