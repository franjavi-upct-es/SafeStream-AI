// ui/src/views/SemanticSearchView.tsx
// Find moderated content by meaning. Results carry identifiers and verdicts;
// opening one loads its decision (and stored text) from the API.

import { useState, type FormEvent } from 'react';

import { ApiError, type Api } from '../api/client';
import type { DecisionItem, SearchResponse } from '../api/types';
import { VerdictTag } from '../components/VerdictTag';
import { age, percent, shortId } from '../lib/format';
import { categoryLabel } from '../lib/severity';

const FILTERS = [
  { value: '', label: 'Any verdict' },
  { value: 'block', label: 'Blocked' },
  { value: 'review_required', label: 'Sent to review' },
  { value: 'allow', label: 'Allowed' },
];

export function SemanticSearchView({ api }: { api: Api }) {
  const [query, setQuery] = useState('');
  const [verdict, setVerdict] = useState('');
  const [result, setResult] = useState<SearchResponse | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const [opened, setOpened] = useState<DecisionItem | null>(null);

  const submit = async (event: FormEvent) => {
    event.preventDefault();
    if (!query.trim()) return;
    setBusy(true);
    setOpened(null);
    try {
      setResult(
        await api.search(query.trim(), {
          limit: 25,
          decision: verdict || undefined,
        }),
      );
      setError(null);
    } catch (e) {
      setError(
        e instanceof ApiError && e.status === 503
          ? 'Search needs the embedding service, which is not running.'
          : e instanceof ApiError
            ? e.message
            : 'Search failed.',
      );
    } finally {
      setBusy(false);
    }
  };

  const open = async (contentId: string) => {
    try {
      setOpened(await api.decision(contentId));
    } catch {
      setError("That item's decision could not be loaded.");
    }
  };

  return (
    <div className="grid min-h-0 flex-1 grid-cols-1 gap-6 p-6 lg:grid-cols-[1fr_28rem]">
      <section className="min-h-0 overflow-y-auto">
        <form role="search" onSubmit={submit} className="flex flex-wrap gap-3">
          <label className="flex-1">
            <span className="sr-only">Search by meaning</span>
            <input
              value={query}
              onChange={(e) => setQuery(e.target.value)}
              maxLength={1000}
              placeholder="Describe what you are looking for, e.g. threats against a referee"
              className="w-full rounded-md bg-raised px-3 py-2 placeholder:text-muted"
            />
          </label>
          <select
            aria-label="Verdict"
            value={verdict}
            onChange={(e) => setVerdict(e.target.value)}
            className="rounded-md bg-raised px-3 py-2"
          >
            {FILTERS.map((f) => (
              <option key={f.value} value={f.value}>
                {f.label}
              </option>
            ))}
          </select>
          <button
            type="submit"
            disabled={busy}
            className="rounded-md bg-focus px-4 py-2 font-bold text-canvas"
          >
            Search
          </button>
        </form>
        {error && (
          <p role="alert" className="mt-4 text-review">
            {error}
          </p>
        )}
        {result && (
          <>
            <p className="mt-4 text-sm text-muted">
              {result.results.length} results in {Math.round(result.took_ms)}{' '}
              ms, model {result.model.name}
            </p>
            {result.results.length === 0 ? (
              <p className="mt-4 text-muted">
                Nothing similar has been moderated yet. Try broader words.
              </p>
            ) : (
              <ol className="mt-2 divide-y divide-line">
                {result.results.map((r) => (
                  <li key={r.content_id}>
                    <button
                      type="button"
                      onClick={() => void open(r.content_id)}
                      className="grid w-full grid-cols-[4rem_7rem_1fr_auto] items-center gap-3 py-2 text-left hover:bg-panel"
                    >
                      <span>{percent(r.similarity)}</span>
                      <VerdictTag verdict={r.decision} />
                      <span className="text-muted">
                        {categoryLabel(r.category)}, {r.source}
                      </span>
                      <span className="text-sm text-muted">
                        {shortId(r.content_id)}, {age(r.created_at)}
                      </span>
                    </button>
                  </li>
                ))}
              </ol>
            )}
          </>
        )}
      </section>
      <aside aria-label="Opened item" className="rounded-xl bg-panel p-5">
        {opened ? (
          <div className="space-y-3">
            <VerdictTag verdict={opened.effective_decision} size="lg" />
            <p className="whitespace-pre-wrap text-lg">
              {opened.content.type === 'image'
                ? 'Image content'
                : (opened.content.text ?? 'Text not stored')}
            </p>
            <p className="text-sm text-muted">
              {categoryLabel(opened.category)}, decided {age(opened.decided_at)}
              , {opened.review_state}
            </p>
          </div>
        ) : (
          <p className="text-muted">
            Open a result to read it and see how it was decided.
          </p>
        )}
      </aside>
    </div>
  );
}
