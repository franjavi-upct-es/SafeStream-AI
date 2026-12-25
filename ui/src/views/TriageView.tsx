// ui/src/views/TriageView.tsx
// Keyboard-first triage: the queue on the left, the focused item on the
// right, one key per action. Live decisions join the queue as they arrive;
// reviews by others take items out of it.

import { useCallback, useEffect, useMemo, useRef, useState } from 'react';

import { ApiError, conflictDecision, type Api } from '../api/client';
import type {
  DecisionItem,
  Explanation,
  LiveMessage,
  Me,
  ReviewAction,
  Verdict,
} from '../api/types';
import { HighlightedText } from '../components/HighlightedText';
import { ImagePreview } from '../components/ImagePreview';
import { ScoreBars } from '../components/ScoreBars';
import { ShortcutHelp } from '../components/ShortcutHelp';
import { VerdictTag } from '../components/VerdictTag';
import { useHotkeys } from '../hooks/useHotkeys';
import { useStream, type StreamStatus } from '../hooks/useStream';
import { age, percent } from '../lib/format';
import type { Command } from '../lib/keys';
import { addLive, applyReview, replace, type QueueFilter } from '../lib/queue';
import { categoryLabel, reasonLabel, stateLabel } from '../lib/severity';

interface Props {
  api: Api;
  me: Me;
  apiKey: string;
  onStatus?: (status: StreamStatus) => void;
  streamOptions?: { socketFactory?: (url: string) => WebSocket; url?: string };
}

type Intent = { action: ReviewAction; finalDecision?: 'allow' | 'block' };

/** What this reviewer may do with this item (mirrors api_gateway.reviews). */
export function allowedIntents(me: Me, item: DecisionItem): Intent[] {
  if (!me.scopes.includes('audit') && !me.scopes.includes('admin')) return [];
  if (!me.role || me.role === 'viewer') return [];
  const senior = me.role === 'supervisor' || me.role === 'admin';
  if (!senior && item.review_state !== 'unreviewed') return [];
  // Only a final verdict can be confirmed; "review" must be resolved.
  const intents: Intent[] =
    item.effective_decision === 'review_required'
      ? []
      : [{ action: 'confirm' }];
  if (item.effective_decision !== 'allow')
    intents.push({ action: 'overturn', finalDecision: 'allow' });
  if (item.effective_decision !== 'block')
    intents.push({ action: 'overturn', finalDecision: 'block' });
  if (!senior) intents.push({ action: 'escalate' });
  return intents;
}

const COMMAND_INTENT: Partial<Record<Command, Intent>> = {
  confirm: { action: 'confirm' },
  'overturn-allow': { action: 'overturn', finalDecision: 'allow' },
  'overturn-block': { action: 'overturn', finalDecision: 'block' },
  escalate: { action: 'escalate' },
};

function intentLabel(intent: Intent, item: DecisionItem): string {
  if (intent.action === 'confirm') return `Confirm ${item.effective_decision}`;
  if (intent.action === 'escalate') return 'Escalate';
  return intent.finalDecision === 'allow' ? 'Allow it' : 'Block it';
}

const INTENT_KEY: Record<string, string> = {
  confirm: 'c',
  allow: 'a',
  block: 'b',
  escalate: 'e',
};

// Which verdicts the queue shows: items waiting for review, or blocked /
// allowed items to spot-check.
const QUEUES: { verdict: Verdict; label: string; empty: string }[] = [
  {
    verdict: 'review_required',
    label: 'Needs review',
    empty: 'Nothing needs review.',
  },
  { verdict: 'block', label: 'Blocked', empty: 'No unreviewed blocks.' },
  { verdict: 'allow', label: 'Allowed', empty: 'No unreviewed allowed items.' },
];

export function TriageView({
  api,
  me,
  apiKey,
  onStatus,
  streamOptions,
}: Props) {
  const [verdict, setVerdict] = useState<Verdict>('review_required');
  const filter = useMemo<QueueFilter>(
    () => ({ states: ['unreviewed', 'escalated'], verdicts: [verdict] }),
    [verdict],
  );
  const [items, setItems] = useState<DecisionItem[]>([]);
  const [cursor, setCursor] = useState<string | null>(null);
  const [selected, setSelected] = useState(0);
  const [loading, setLoading] = useState(true);
  const [busy, setBusy] = useState(false);
  const [notice, setNotice] = useState<string | null>(null);
  // Per-item state is keyed by the item, so moving on resets it.
  const [draft, setDraft] = useState({ id: '', text: '' });
  const [revealedId, setRevealedId] = useState<string | null>(null);
  const [highlight, setHighlight] = useState(true);
  const [help, setHelp] = useState(false);
  const [explanations, setExplanations] = useState<
    Record<string, Explanation | 'failed'>
  >({});
  const noteRef = useRef<HTMLTextAreaElement>(null);
  const attempt = useRef<{ key: string; id: string } | null>(null);

  const load = useCallback(async () => {
    setLoading(true);
    try {
      const page = await api.queue({
        state: filter.states,
        decision: filter.verdicts,
        limit: 50,
      });
      setItems(page.items);
      setCursor(page.next_cursor);
      setNotice(null);
    } catch (error) {
      setNotice(
        error instanceof ApiError
          ? error.message
          : 'The queue could not be loaded.',
      );
    } finally {
      setLoading(false);
    }
  }, [api, filter.states, filter.verdicts]);

  useEffect(() => {
    let cancelled = false;
    api
      .queue({ state: filter.states, decision: filter.verdicts, limit: 50 })
      .then((page) => {
        if (cancelled) return;
        setItems(page.items);
        setCursor(page.next_cursor);
        setSelected(0);
      })
      .catch((error) => {
        if (!cancelled)
          setNotice(
            error instanceof ApiError
              ? error.message
              : 'The queue could not be loaded.',
          );
      })
      .finally(() => !cancelled && setLoading(false));
    return () => {
      cancelled = true;
    };
  }, [api, filter.states, filter.verdicts]);

  const onMessage = useCallback(
    (message: LiveMessage) => {
      setItems((queue) =>
        message.type === 'decision'
          ? addLive(queue, message.data, filter)
          : applyReview(queue, message.data, filter),
      );
    },
    [filter],
  );
  const status = useStream(apiKey, {
    onMessage,
    onResync: () => void load(),
    ...streamOptions,
  });
  useEffect(() => onStatus?.(status), [onStatus, status]);

  const current = items[Math.min(selected, items.length - 1)] ?? null;

  // Live rows carry only a preview: fetch the full item when it is opened.
  useEffect(() => {
    if (!current?.partial) return;
    let cancelled = false;
    api
      .decision(current.content_id)
      .then((fresh) => {
        if (!cancelled && fresh.event_id === current.event_id)
          setItems((q) => replace(q, fresh, filter));
      })
      .catch(() => undefined);
    return () => {
      cancelled = true;
    };
  }, [api, current, filter]);

  const currentId = current?.event_id ?? '';
  const note = draft.id === currentId ? draft.text : '';
  const revealed = revealedId === currentId;
  const toggleReveal = () =>
    setRevealedId((id) => (id === currentId ? null : currentId));

  // Highlighting is computed on demand, once per item.
  useEffect(() => {
    if (
      !current ||
      current.partial ||
      !highlight ||
      current.content.type !== 'text'
    )
      return;
    if (explanations[current.event_id]) return;
    let cancelled = false;
    api
      .explanation(current.event_id, current.category)
      .then(
        (e) =>
          !cancelled &&
          setExplanations((m) => ({ ...m, [current.event_id]: e })),
      )
      .catch(
        () =>
          !cancelled &&
          setExplanations((m) => ({ ...m, [current.event_id]: 'failed' })),
      );
    return () => {
      cancelled = true;
    };
  }, [api, current, highlight, explanations]);

  // Keep a page ahead of the auditor
  useEffect(() => {
    if (!cursor || loading || selected < items.length - 5) return;
    let cancelled = false;
    api
      .queue({
        state: filter.states,
        decision: filter.verdicts,
        limit: 50,
        cursor,
      })
      .then((page) => {
        if (cancelled) return;
        setItems((q) => [
          ...q,
          ...page.items.filter(
            (i) => !q.some((x) => x.event_id === i.event_id),
          ),
        ]);
        setCursor(page.next_cursor);
      })
      .catch(() => undefined);
    return () => {
      cancelled = true;
    };
  }, [api, cursor, filter, items.length, loading, selected]);

  const intents = useMemo(
    () => (current ? allowedIntents(me, current) : []),
    [me, current],
  );

  const act = useCallback(
    async (intent: Intent) => {
      if (!current || busy) return;
      const permitted = intents.some(
        (i) =>
          i.action === intent.action &&
          i.finalDecision === intent.finalDecision,
      );
      if (!permitted) {
        setNotice(
          intents.length === 0
            ? 'Your role cannot review this item.'
            : 'That action does not apply to this item.',
        );
        return;
      }
      // The same attempt keeps its id, so a retry after a network error is
      // recorded once.
      const attemptKey = `${current.event_id}:${intent.action}:${intent.finalDecision ?? ''}`;
      if (attempt.current?.key !== attemptKey)
        attempt.current = { key: attemptKey, id: crypto.randomUUID() };
      setBusy(true);
      try {
        const result = await api.review({
          decisionEventId: current.event_id,
          action: intent.action,
          finalDecision: intent.finalDecision,
          note,
          expectedReviewId: current.latest_review?.event_id ?? null,
          reviewId: attempt.current.id,
        });
        attempt.current = null;
        setItems((q) => replace(q, result.decision, filter));
        setDraft({ id: '', text: '' });
        setNotice(null);
      } catch (error) {
        const fresh = conflictDecision(error);
        if (fresh) {
          attempt.current = null;
          setItems((q) => replace(q, fresh, filter));
          setNotice(
            'Someone else reviewed this item first. The queue shows their decision.',
          );
        } else {
          setNotice(
            error instanceof ApiError
              ? error.message
              : 'The review could not be saved. Try again.',
          );
        }
      } finally {
        setBusy(false);
      }
    },
    [api, busy, current, filter, intents, note],
  );

  useHotkeys((command) => {
    const intent = COMMAND_INTENT[command];
    if (intent) return void act(intent);
    switch (command) {
      case 'next':
        return setSelected((s) =>
          Math.min(s + 1, Math.max(items.length - 1, 0)),
        );
      case 'previous':
        return setSelected((s) => Math.max(s - 1, 0));
      case 'toggle-highlight':
        return setHighlight((h) => !h);
      case 'reveal-image':
        return toggleReveal();
      case 'focus-note':
        return noteRef.current?.focus();
      case 'reload':
        return void load();
      case 'help':
        return setHelp(true);
    }
  }, !help);

  const explanation = current ? explanations[current.event_id] : undefined;

  return (
    <div className="grid min-h-0 flex-1 grid-cols-1 lg:grid-cols-[24rem_1fr]">
      <section
        aria-label="Queue"
        className="min-h-0 overflow-y-auto border-r border-line"
      >
        <header className="space-y-2 px-4 py-3">
          <div className="flex items-baseline justify-between">
            <h2 className="font-bold">Not reviewed yet</h2>
            <span className="text-sm text-muted">
              {items.length}
              {cursor ? '+' : ''}
            </span>
          </div>
          <div role="group" aria-label="Queue" className="flex gap-1 text-sm">
            {QUEUES.map((q) => (
              <button
                key={q.verdict}
                type="button"
                aria-pressed={verdict === q.verdict}
                onClick={() => setVerdict(q.verdict)}
                className={`rounded-md px-2.5 py-1 ${verdict === q.verdict ? 'bg-raised font-bold' : 'text-muted'}`}
              >
                {q.label}
              </button>
            ))}
          </div>
        </header>
        {loading && items.length === 0 ? (
          <p className="px-4 text-muted">Loading the queue…</p>
        ) : items.length === 0 ? (
          <p className="px-4 text-muted">
            {QUEUES.find((q) => q.verdict === verdict)?.empty} New items appear
            here as they are decided.
          </p>
        ) : (
          <ol>
            {items.map((item, index) => (
              <li key={item.event_id}>
                <button
                  type="button"
                  onClick={() => setSelected(index)}
                  aria-current={item === current}
                  className={`block w-full border-l-4 px-4 py-2.5 text-left ${
                    item === current
                      ? 'border-focus bg-panel'
                      : 'border-transparent hover:bg-panel/60'
                  }`}
                >
                  <span className="flex items-center justify-between text-sm">
                    <span
                      className={
                        item.review_state === 'escalated'
                          ? 'font-bold text-escalated'
                          : 'text-muted'
                      }
                    >
                      {item.review_state === 'escalated'
                        ? 'Escalated'
                        : categoryLabel(item.category)}
                      {item.score !== null && ` ${percent(item.score)}`}
                    </span>
                    <span className="text-muted">{age(item.decided_at)}</span>
                  </span>
                  <span className="mt-0.5 line-clamp-2 block">
                    {item.content.type === 'image'
                      ? 'Image'
                      : (item.content.text ?? 'Text not stored')}
                  </span>
                </button>
              </li>
            ))}
          </ol>
        )}
      </section>

      <section aria-label="Item" className="flex min-h-0 flex-col">
        {current ? (
          <>
            <div className="flex-1 space-y-6 overflow-y-auto p-6">
              <header className="flex flex-wrap items-center gap-x-4 gap-y-1">
                <VerdictTag verdict={current.effective_decision} size="lg" />
                <span className="text-muted">
                  {reasonLabel(current.reason)}
                </span>
                <span className="text-muted">
                  {stateLabel(current.review_state)}
                </span>
                <span className="ml-auto text-sm text-muted">
                  {current.content.source ?? 'unknown source'}, policy{' '}
                  {current.policy_version}
                </span>
              </header>

              {current.content.type === 'image' ? (
                current.content.media_url ? (
                  <ImagePreview
                    key={current.content.media_url}
                    api={api}
                    path={current.content.media_url}
                    revealed={revealed}
                    onToggle={toggleReveal}
                  />
                ) : (
                  <p className="text-muted">
                    The image for this item is not available.
                  </p>
                )
              ) : current.content.text ? (
                <div className="max-w-3xl">
                  <HighlightedText
                    text={current.content.text}
                    spans={
                      explanation && explanation !== 'failed'
                        ? explanation.spans
                        : null
                    }
                    enabled={highlight}
                  />
                  <p className="mt-2 text-sm text-muted">
                    {!highlight
                      ? 'Highlighting is off. Press h to show which words drove the score.'
                      : explanation === 'failed'
                        ? 'Highlighting is unavailable for this item.'
                        : explanation
                          ? `Underlined words raised the ${categoryLabel(explanation.category).toLowerCase()} score most${explanation.truncated ? ' (first 64 words only)' : ''}.`
                          : 'Working out which words drove the score…'}
                  </p>
                </div>
              ) : (
                <p className="text-muted">
                  The text of this item was not stored.
                </p>
              )}

              <ScoreBars
                scores={current.scores}
                thresholds={current.thresholds}
                highlight={current.category}
              />

              {current.semantic_match && (
                <p className="text-sm">
                  Nearly identical (
                  {percent(current.semantic_match.similarity, 1)}) to an item
                  already sanctioned for{' '}
                  {categoryLabel(current.semantic_match.category).toLowerCase()}
                  .
                </p>
              )}
              {current.missing_workers.length > 0 && (
                <p className="text-sm text-review">
                  Decided without: {current.missing_workers.join(', ')}. Judge
                  the content yourself.
                </p>
              )}
            </div>

            <footer className="border-t border-line bg-panel p-4">
              {notice && (
                <p role="alert" className="mb-3 text-review">
                  {notice}
                </p>
              )}
              <div className="flex flex-wrap items-end gap-3">
                <label className="min-w-64 flex-1">
                  <span className="sr-only">Note</span>
                  <textarea
                    ref={noteRef}
                    value={note}
                    onChange={(e) =>
                      setDraft({ id: currentId, text: e.target.value })
                    }
                    onKeyDown={(e) =>
                      e.key === 'Escape' && e.currentTarget.blur()
                    }
                    maxLength={2000}
                    rows={1}
                    placeholder="Note for the record (n)"
                    className="w-full resize-none rounded-md bg-raised px-3 py-2 placeholder:text-muted"
                  />
                </label>
                {intents.length === 0 ? (
                  <p className="text-sm text-muted">
                    {me.role && me.role !== 'viewer'
                      ? 'A supervisor decides this item.'
                      : 'You can read the queue but not review it.'}
                  </p>
                ) : (
                  intents.map((intent) => {
                    const key =
                      INTENT_KEY[intent.finalDecision ?? intent.action] ?? '';
                    return (
                      <button
                        key={`${intent.action}-${intent.finalDecision ?? ''}`}
                        type="button"
                        disabled={busy}
                        onClick={() => void act(intent)}
                        className={`rounded-md px-4 py-2 font-bold disabled:opacity-50 ${
                          intent.finalDecision === 'block'
                            ? 'bg-block text-canvas'
                            : intent.finalDecision === 'allow'
                              ? 'bg-allow text-canvas'
                              : intent.action === 'escalate'
                                ? 'bg-escalated text-canvas'
                                : 'bg-raised'
                        }`}
                      >
                        {intentLabel(intent, current)}{' '}
                        <kbd className="ml-1 font-normal opacity-70">{key}</kbd>
                      </button>
                    );
                  })
                )}
              </div>
            </footer>
          </>
        ) : (
          <div className="m-auto max-w-sm p-6 text-center text-muted">
            {notice && (
              <p role="alert" className="mb-3 text-review">
                {notice}
              </p>
            )}
            <p>{loading ? 'Loading…' : 'You are up to date.'}</p>
            <p className="mt-2 text-sm">
              Press <kbd>?</kbd> for shortcuts.
            </p>
          </div>
        )}
      </section>
      <ShortcutHelp open={help} onClose={() => setHelp(false)} />
    </div>
  );
}
