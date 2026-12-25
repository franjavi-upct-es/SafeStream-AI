// ui/src/App.tsx

import { useMemo, useState } from 'react';

import { Api, keyStore } from './api/client';
import type { Me } from './api/types';
import { LiveStatus } from './components/LiveStatus';
import type { StreamStatus } from './hooks/useStream';
import { LoginView } from './views/LoginView';
import { MLOpsView } from './views/MLOpsView';
import { SemanticSearchView } from './views/SemanticSearchView';
import { TriageView } from './views/TriageView';

type View = 'triage' | 'search' | 'mlops';
const VIEWS: { id: View; label: string }[] = [
  { id: 'triage', label: 'Triage' },
  { id: 'search', label: 'Search' },
  { id: 'mlops', label: 'Models' },
];

export function App() {
  const [session, setSession] = useState<{ key: string; me: Me } | null>(null);
  const [view, setView] = useState<View>('triage');
  const [status, setStatus] = useState<StreamStatus>('connecting');
  const api = useMemo(() => (session ? new Api(session.key) : null), [session]);

  if (!session || !api) {
    return (
      <LoginView
        onSignedIn={(key, me) => {
          keyStore.save(key);
          setSession({ key, me });
        }}
      />
    );
  }

  return (
    <div className="flex h-screen flex-col">
      <header className="flex flex-wrap items-center gap-x-6 gap-y-1 border-b border-line px-4 py-2">
        <h1 className="font-bold">SafeStream</h1>
        <nav aria-label="Views" className="flex gap-1">
          {VIEWS.map((v) => (
            <button
              key={v.id}
              type="button"
              aria-current={view === v.id ? 'page' : undefined}
              onClick={() => setView(v.id)}
              className={`rounded-md px-3 py-1 ${view === v.id ? 'bg-raised font-bold' : 'text-muted'}`}
            >
              {v.label}
            </button>
          ))}
        </nav>
        {view === 'triage' && <LiveStatus status={status} />}
        <span className="ml-auto text-sm text-muted">
          {session.me.name}
          {session.me.role ? `, ${session.me.role}` : ''}
        </span>
        <button
          type="button"
          onClick={() => {
            keyStore.clear();
            setSession(null);
          }}
          className="text-sm underline"
        >
          Sign out
        </button>
      </header>
      <main className="flex min-h-0 flex-1">
        {view === 'triage' && (
          <TriageView
            api={api}
            me={session.me}
            apiKey={session.key}
            onStatus={setStatus}
          />
        )}
        {view === 'search' && <SemanticSearchView api={api} />}
        {view === 'mlops' && <MLOpsView api={api} />}
      </main>
    </div>
  );
}
