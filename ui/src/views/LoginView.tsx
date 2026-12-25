// ui/src/views/LoginView.tsx
// Personal API keys are created with `make api-key` and kept only for this
// browser tab (sessionStorage).

import { useState, type FormEvent } from 'react';

import { Api, ApiError } from '../api/client';
import type { Me } from '../api/types';

interface Props {
  onSignedIn: (key: string, me: Me) => void;
  makeApi?: (key: string) => Api;
}

export function LoginView({
  onSignedIn,
  makeApi = (key) => new Api(key),
}: Props) {
  const [key, setKey] = useState('');
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  const submit = async (event: FormEvent) => {
    event.preventDefault();
    setBusy(true);
    try {
      const trimmed = key.trim();
      onSignedIn(trimmed, await makeApi(trimmed).me());
    } catch (e) {
      setError(
        e instanceof ApiError && e.status === 401
          ? 'That key is not valid, has expired or was revoked.'
          : 'The API cannot be reached. Check that the stack is running.',
      );
    } finally {
      setBusy(false);
    }
  };

  return (
    <main className="grid min-h-screen place-items-center p-6">
      <form onSubmit={submit} className="w-full max-w-md space-y-4">
        <h1 className="text-3xl font-bold">SafeStream triage</h1>
        <p className="text-muted">
          Sign in with your personal API key. It stays in this tab only and is
          forgotten when you close it.
        </p>
        <label className="block space-y-1">
          <span>API key</span>
          <input
            type="password"
            autoComplete="off"
            spellCheck={false}
            value={key}
            onChange={(e) => setKey(e.target.value)}
            placeholder="ssk_…"
            className="w-full rounded-md bg-raised px-3 py-2"
          />
        </label>
        {error && (
          <p role="alert" className="text-block">
            {error}
          </p>
        )}
        <button
          type="submit"
          disabled={busy || !key.trim()}
          className="rounded-md bg-focus px-4 py-2 font-bold text-canvas disabled:opacity-50"
        >
          Sign in
        </button>
      </form>
    </main>
  );
}
