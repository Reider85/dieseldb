import { useRouter } from 'next/router';
import { useEffect, useState } from 'react';
import { getSchema, TableSchema } from '../lib/api';

export default function Schema() {
  const router = useRouter();
  const queryTable = router.query.table;
  const table = typeof queryTable === 'string' ? queryTable : '';
  const [schema, setSchema] = useState<TableSchema | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    if (!table) {
      return;
    }
    let active = true;
    getSchema(table)
      .then((body) => {
        if (active) {
          setSchema(body);
          setError(null);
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
  }, [table]);

  if (error) {
    return <p className="error">{error}</p>;
  }
  if (!schema) {
    return <p>Loading schema…</p>;
  }

  return (
    <section>
      <h1>Schema: {schema.table}</h1>
      <h2>Columns</h2>
      <table>
        <thead>
          <tr><th>Name</th><th>Type</th><th>Nullable</th><th>Primary key</th></tr>
        </thead>
        <tbody>
          {schema.columns.map((column) => (
            <tr key={column.name}>
              <td>{column.name}</td>
              <td>{column.type}</td>
              <td>{column.nullable ? 'yes' : 'no'}</td>
              <td>{column.primaryKey ? 'yes' : 'no'}</td>
            </tr>
          ))}
        </tbody>
      </table>
      <h2>Indexes</h2>
      <table>
        <thead>
          <tr><th>Name</th><th>Type</th><th>Columns</th><th>Unique</th></tr>
        </thead>
        <tbody>
          {schema.indexes.map((index) => (
            <tr key={index.name}>
              <td>{index.name}</td>
              <td>{index.type}</td>
              <td>{index.columns.join(', ')}</td>
              <td>{index.unique ? 'yes' : 'no'}</td>
            </tr>
          ))}
        </tbody>
      </table>
      <h2>Foreign keys</h2>
      <table>
        <thead>
          <tr><th>Name</th><th>Column</th><th>References</th><th>On delete</th></tr>
        </thead>
        <tbody>
          {schema.foreignKeys.map((foreignKey) => (
            <tr key={foreignKey.name}>
              <td>{foreignKey.name}</td>
              <td>{foreignKey.column}</td>
              <td>{foreignKey.parentTable}({foreignKey.parentColumn})</td>
              <td>{foreignKey.onDelete}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </section>
  );
}
