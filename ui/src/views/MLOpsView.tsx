// ui/src/views/MLOpsView.tsx
// The MLOps view: what the pipeline decided, how humans disagreed, how fast it
// was, whether the models are still right, and where they came from.

import { useEffect, useState } from 'react';

import { ApiError, type Api } from '../api/client';
import type {
  MetricsSummary,
  ModelHealth as Health,
  Verdict,
} from '../api/types';
import { ModelHealth } from '../components/ModelHealth';
import { VerdictTag } from '../components/VerdictTag';
import { age, percent } from '../lib/format';
import { reasonLabel } from '../lib/severity';

const WINDOWS = [
  { minutes: 15, label: '15 minutes' },
  { minutes: 60, label: '1 hour' },
  { minutes: 24 * 60, label: '24 hours' },
];
const SLO_P95_MS: Record<string, number> = { text: 800, image: 1500 };
const VERDICTS: Verdict[] = ['block', 'review_required', 'allow'];

export function MLOpsView({
  api,
  refreshMs = 15_000,
}: {
  api: Api;
  refreshMs?: number;
}) {
  const [window, setWindow] = useState(60);
  const [data, setData] = useState<MetricsSummary | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [health, setHealth] = useState<Health | null>(null);
  const [healthError, setHealthError] = useState(false);

  useEffect(() => {
    let cancelled = false;
    const fetchOnce = () =>
      api
        .metrics(window)
        .then((d) => {
          if (!cancelled) {
            setData(d);
            setError(null);
          }
        })
        .catch(
          (e) =>
            !cancelled &&
            setError(
              e instanceof ApiError ? e.message : 'Metrics are unavailable.',
            ),
        );
    void fetchOnce();
    const timer = setInterval(fetchOnce, refreshMs);
    return () => {
      cancelled = true;
      clearInterval(timer);
    };
  }, [api, window, refreshMs]);

  // Models are checked every few minutes at most, whatever window is shown.
  useEffect(() => {
    let cancelled = false;
    const fetchOnce = () =>
      api
        .modelHealth()
        .then((h) => {
          if (!cancelled) {
            setHealth(h);
            setHealthError(false);
          }
        })
        .catch(() => !cancelled && setHealthError(true));
    void fetchOnce();
    const timer = setInterval(fetchOnce, refreshMs);
    return () => {
      cancelled = true;
      clearInterval(timer);
    };
  }, [api, refreshMs]);

  return (
    <div className="min-h-0 flex-1 space-y-8 overflow-y-auto p-6">
      <div
        className="flex items-center gap-2"
        role="group"
        aria-label="Time window"
      >
        {WINDOWS.map((w) => (
          <button
            key={w.minutes}
            type="button"
            aria-pressed={window === w.minutes}
            onClick={() => setWindow(w.minutes)}
            className={`rounded-md px-3 py-1.5 ${window === w.minutes ? 'bg-focus font-bold text-canvas' : 'bg-raised'}`}
          >
            {w.label}
          </button>
        ))}
      </div>
      {error && (
        <p role="alert" className="text-review">
          {error}
        </p>
      )}
      {data && (
        <>
          <section aria-label="Decisions" className="grid gap-6 md:grid-cols-3">
            {VERDICTS.map((v) => (
              <div key={v}>
                <VerdictTag verdict={v} />
                <p className="text-4xl font-bold">
                  {data.decisions.by_decision[v] ?? 0}
                </p>
              </div>
            ))}
          </section>

          <section
            aria-label="Human review"
            className="grid gap-6 md:grid-cols-3"
          >
            <div>
              <h3 className="text-muted">Waiting for review</h3>
              <p className="text-3xl font-bold">{data.queue.unreviewed}</p>
              <p className="text-sm text-escalated">
                {data.queue.escalated} escalated
              </p>
            </div>
            <div>
              <h3 className="text-muted">Reviews in this window</h3>
              <p className="text-3xl font-bold">{data.reviews.total}</p>
            </div>
            <div>
              <h3 className="text-muted">Overturned by reviewers</h3>
              <p className="text-3xl font-bold">
                {percent(data.reviews.overturn_rate, 1)}
              </p>
              <p className="text-sm text-muted">
                Share of reviewed blocks and allows that were reversed
              </p>
            </div>
          </section>

          <section aria-label="Latency">
            <h3 className="mb-2 font-bold">Event to decision</h3>
            <table className="w-full max-w-xl text-left">
              <thead className="text-sm text-muted">
                <tr>
                  <th className="py-1 font-normal">Content</th>
                  <th className="font-normal">Decided</th>
                  <th className="font-normal">p50</th>
                  <th className="font-normal">p95</th>
                  <th className="font-normal">Target p95</th>
                </tr>
              </thead>
              <tbody>
                {Object.entries(data.latency_ms).map(([type, l]) => {
                  const target = SLO_P95_MS[type];
                  const over =
                    target !== undefined && l.p95 !== null && l.p95 > target;
                  return (
                    <tr key={type} className="border-t border-line">
                      <td className="py-1.5 capitalize">{type}</td>
                      <td>{l.count}</td>
                      <td>{l.p50 ?? '–'} ms</td>
                      <td className={over ? 'font-bold text-block' : ''}>
                        {l.p95 ?? '–'} ms
                      </td>
                      <td className="text-muted">
                        {target ? `${target} ms` : '–'}
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
            <p className="mt-2 text-sm text-muted">
              {Object.entries(data.decisions.by_reason)
                .map(([reason, n]) => `${reasonLabel(reason)}: ${n}`)
                .join('. ')}
            </p>
          </section>

          <section aria-label="Model health">
            <h3 className="mb-3 font-bold">Model health</h3>
            {healthError && (
              <p role="alert" className="text-review">
                Model reports are unavailable.
              </p>
            )}
            {health && <ModelHealth health={health} />}
          </section>

          <section
            aria-label="Models and policies"
            className="grid gap-6 lg:grid-cols-2"
          >
            <div>
              <h3 className="mb-2 font-bold">Models in use</h3>
              <ul className="space-y-1">
                {data.models.map((m) => (
                  <li
                    key={`${m.worker}-${m.version}`}
                    className="flex justify-between gap-4"
                  >
                    <span>
                      {m.worker}: {m.name}{' '}
                      <span className="text-muted">
                        {m.version.slice(0, 12)}
                      </span>
                    </span>
                    <span className="text-muted">
                      {m.results} results, p95 {m.inference_p95_ms ?? '–'} ms
                    </span>
                  </li>
                ))}
              </ul>
            </div>
            <div>
              <h3 className="mb-2 font-bold">Policies applied</h3>
              <ul className="space-y-1">
                {data.policies.map((p) => (
                  <li key={p.version} className="flex justify-between">
                    <span>{p.version}</span>
                    <span className="text-muted">{p.decisions} decisions</span>
                  </li>
                ))}
              </ul>
            </div>
          </section>

          {health && health.models.length > 0 && (
            <section aria-label="Model lineage">
              <h3 className="mb-2 font-bold">Where each model came from</h3>
              <table className="w-full max-w-4xl text-left">
                <thead className="text-sm text-muted">
                  <tr>
                    <th className="py-1 font-normal">Model</th>
                    <th className="font-normal">Version</th>
                    <th className="font-normal">Source</th>
                    <th className="font-normal">First served</th>
                  </tr>
                </thead>
                <tbody>
                  {health.models.map((m) => (
                    <tr
                      key={`${m.worker}-${m.name}-${m.version}`}
                      className="border-t border-line"
                    >
                      <td className="py-1.5">
                        {m.worker}: {m.name}
                      </td>
                      <td>{m.version}</td>
                      <td className="break-all text-muted">{m.uri}</td>
                      <td>{age(m.first_served_at)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </section>
          )}
        </>
      )}
    </div>
  );
}
