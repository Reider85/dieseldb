import { useCallback, useEffect, useState } from 'react';
import {
  createRole,
  createUser,
  deleteRole,
  deleteUser,
  getUsers,
  type AdminRole,
  type AdminUser,
} from '../lib/api';

export default function Users() {
  const [users, setUsers] = useState<AdminUser[]>([]);
  const [roles, setRoles] = useState<AdminRole[]>([]);
  const [name, setName] = useState('');
  const [password, setPassword] = useState('');
  const [role, setRole] = useState('');
  const [error, setError] = useState<string | null>(null);

  const refresh = useCallback(() => {
    getUsers()
      .then((body) => {
        setUsers(body.users);
        setRoles(body.roles);
      })
      .catch((cause: Error) => setError(cause.message));
  }, []);

  useEffect(() => {
    refresh();
  }, [refresh]);

  const run = (action: Promise<unknown>) => {
    setError(null);
    action.then(refresh).catch((cause: Error) => setError(cause.message));
  };

  return (
    <section>
      <h1>Users &amp; Roles</h1>
      {error && <p className="error">{error}</p>}
      <form
        className="admin-form"
        onSubmit={(event) => {
          event.preventDefault();
          run(createUser(name, password, role));
          setName('');
          setPassword('');
        }}
      >
        <input placeholder="User name" value={name} onChange={(event) => setName(event.target.value)} />
        <input
          type="password"
          placeholder="Password"
          value={password}
          onChange={(event) => setPassword(event.target.value)}
        />
        <input placeholder="Roles (comma-separated)" value={role} onChange={(event) => setRole(event.target.value)} />
        <button type="submit">Create user</button>
      </form>
      <form
        className="admin-form"
        onSubmit={(event) => {
          event.preventDefault();
          run(createRole(name));
          setName('');
        }}
      >
        <input placeholder="Role name" value={name} onChange={(event) => setName(event.target.value)} />
        <button type="submit">Create role</button>
      </form>
      <h2>Users</h2>
      <table className="data-table">
        <thead><tr><th>Name</th><th>Roles</th><th>Created</th><th /></tr></thead>
        <tbody>
          {users.map((user) => (
            <tr key={user.name}>
              <td>{user.name}</td>
              <td>{user.roles.join(', ')}</td>
              <td>{user.createdAt}</td>
              <td><button type="button" onClick={() => run(deleteUser(user.name))}>Delete</button></td>
            </tr>
          ))}
        </tbody>
      </table>
      <h2>Roles</h2>
      <table className="data-table">
        <thead><tr><th>Name</th><th>BYPASSRLS</th><th /></tr></thead>
        <tbody>
          {roles.map((entry) => (
            <tr key={entry.name}>
              <td>{entry.name}</td>
              <td>{entry.bypassRls ? 'yes' : 'no'}</td>
              <td><button type="button" onClick={() => run(deleteRole(entry.name))}>Delete</button></td>
            </tr>
          ))}
        </tbody>
      </table>
    </section>
  );
}
