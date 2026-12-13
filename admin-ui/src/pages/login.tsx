import { useRouter } from 'next/router';
import { FormEvent, useState } from 'react';
import { login } from '../lib/api';

export default function Login() {
  const router = useRouter();
  const [userName, setUserName] = useState('admin');
  const [password, setPassword] = useState('');
  const [error, setError] = useState<string | null>(null);

  const submit = async (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    setError(null);
    try {
      await login(userName, password);
      await router.push('/');
    } catch (cause) {
      setError((cause as Error).message);
    }
  };

  return (
    <section className="login">
      <h1>Login</h1>
      <form onSubmit={submit}>
        <label>
          Username
          <input value={userName} onChange={(event) => setUserName(event.target.value)} autoComplete="username" />
        </label>
        <label>
          Password
          <input type="password" value={password} onChange={(event) => setPassword(event.target.value)} autoComplete="current-password" />
        </label>
        <button type="submit">Sign in</button>
      </form>
      {error && <p className="error">{error}</p>}
    </section>
  );
}
