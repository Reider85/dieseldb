import Link from 'next/link';
import { useEffect, useState } from 'react';
import { getTables } from '../lib/api';

export default function Tables() {
  const [tables, setTables] = useState<string[]>([]);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let active = true;
    getTables()
      .then((body) => {
        if (active) {
          setTables(body);
        }
      })
      .catch((cause: Error) => {
        if (active) {
          setError(cause.message);
        }
      });
    return () => {
      active = false;
    };
  }, []);

  if (error) {
    return <p className="error">{error}</p>;
  }

  return (
    <section>
      <h1>Tables</h1>
      <ul className="list">
        {tables.map((table) => (
          <li key={table}>
            <Link href={`/schema?table=${encodeURIComponent(table)}`}>{table}</Link>
          </li>
        ))}
      </ul>
      {tables.length === 0 && <p>No user tables yet.</p>}
    </section>
  );
}
