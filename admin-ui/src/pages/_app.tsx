import type { AppProps } from 'next/app';
import Link from 'next/link';
import { useRouter } from 'next/router';
import { useEffect, useState } from 'react';
import { isAuthenticated, logout } from '../lib/api';
import '../styles/globals.css';

export default function App({ Component, pageProps }: AppProps) {
  const router = useRouter();
  const [signedIn, setSignedIn] = useState(false);

  useEffect(() => {
    setSignedIn(isAuthenticated());
  }, []);

  return (
    <div className="shell">
      <header className="topbar">
        <Link href="/" className="brand">DieselDB Admin</Link>
        <nav>
          <Link href="/">Dashboard</Link>
          <Link href="/tables">Tables</Link>
          <Link href="/query">SQL Editor</Link>
          <Link href="/users">Users</Link>
          <Link href="/backups">Backups</Link>
          <Link href="/replication">Replication</Link>
          <Link href="/traces">Traces</Link>
          {!signedIn && <Link href="/login">Login</Link>}
          {signedIn && <button type="button" onClick={() => logout().catch(() => router.push('/login'))}>Logout</button>}
        </nav>
      </header>
      <main>
        <Component {...pageProps} />
      </main>
    </div>
  );
}
