// ui/src/lib/lib.test.ts

import { describe, expect, it } from 'vitest';

import { item } from '../test/fixtures';
import { age, percent } from './format';
import { segments } from './highlight';
import { commandFor } from './keys';
import { addLive, applyReview, DEFAULT_FILTER, replace } from './queue';
import { categoryLabel, verdictTone } from './severity';

describe('highlight segments', () => {
  const text = 'you are an idiot';
  const spans = [
    { start: 0, end: 3, weight: 0.02 },
    { start: 4, end: 7, weight: -0.1 },
    { start: 8, end: 10, weight: 0.01 },
    { start: 11, end: 16, weight: 0.4 },
  ];

  it('covers the whole text, in order', () => {
    expect(
      segments(text, spans)
        .map((s) => s.text)
        .join(''),
    ).toBe(text);
  });

  it('marks only words that raise the score, relative to the strongest', () => {
    const marked = segments(text, spans).filter((s) => s.level > 0);
    expect(marked.map((s) => [s.text, s.level])).toEqual([['idiot', 4]]);
  });

  it('ignores spans outside the text and overlaps', () => {
    const out = segments('abc', [
      { start: 0, end: 2, weight: 1 },
      { start: 1, end: 3, weight: 1 },
      { start: 2, end: 99, weight: 1 },
    ]);
    expect(out.map((s) => s.text)).toEqual(['ab', 'c']);
  });

  it('returns plain text when nothing contributes', () => {
    expect(segments('hi', [{ start: 0, end: 2, weight: -1 }])).toEqual([
      { text: 'hi', level: 0, weight: 0 },
    ]);
  });
});

describe('keyboard map', () => {
  const key = (k: string, extra: Partial<KeyboardEvent> = {}) =>
    commandFor({
      key: k,
      ctrlKey: false,
      metaKey: false,
      altKey: false,
      target: document.body,
      ...extra,
    });

  it('maps triage keys', () => {
    expect([
      key('j'),
      key('ArrowUp'),
      key('c'),
      key('a'),
      key('b'),
      key('e'),
      key('?'),
    ]).toEqual([
      'next',
      'previous',
      'confirm',
      'overturn-allow',
      'overturn-block',
      'escalate',
      'help',
    ]);
  });

  it('ignores modified keys and typing in fields', () => {
    expect(key('c', { ctrlKey: true })).toBeNull();
    expect(key('c', { target: document.createElement('textarea') })).toBeNull();
    expect(key('x')).toBeNull();
  });
});

describe('live queue', () => {
  const live = {
    event_id: 'e-live',
    content_id: 'c-live',
    idempotency_key: 'c-live:1',
    decision: 'review_required' as const,
    reason: 'threshold',
    category: 'insult',
    score: 0.4,
    content_type: 'text' as const,
    source: 'api',
    preview: 'hello',
    policy_version: 'p',
    decided_at: new Date().toISOString(),
  };

  it('adds review-worthy decisions once', () => {
    const once = addLive([], live, DEFAULT_FILTER);
    expect(once).toHaveLength(1);
    expect(once[0]?.content.text).toBe('hello');
    expect(addLive(once, live, DEFAULT_FILTER)).toBe(once);
    expect(addLive([], { ...live, decision: 'block' }, DEFAULT_FILTER)).toEqual(
      [],
    );
  });

  it('drops items reviewed elsewhere and keeps escalations', () => {
    const a = item();
    const b = item();
    const review = (action: 'confirm' | 'escalate', target: string) => ({
      event_id: `r-${action}`,
      content_id: 'c',
      decision_event_id: target,
      action,
      final_decision: null,
      reviewer_role: 'auditor' as const,
      occurred_at: new Date().toISOString(),
    });
    expect(
      applyReview([a, b], review('confirm', a.event_id), DEFAULT_FILTER),
    ).toEqual([b]);
    const escalated = applyReview(
      [a, b],
      review('escalate', a.event_id),
      DEFAULT_FILTER,
    );
    expect(escalated[0]?.review_state).toBe('escalated');
    expect(
      replace([a, b], { ...a, review_state: 'confirmed' }, DEFAULT_FILTER),
    ).toEqual([b]);
  });
});

describe('labels and formats', () => {
  it('labels verdicts and categories', () => {
    expect(verdictTone('review_required').label).toBe('Review');
    expect(categoryLabel('severe_toxic')).toBe('Severe toxic');
    expect(categoryLabel(null)).toBe('No category');
  });

  it('formats ages and percentages', () => {
    const now = Date.parse('2026-11-22T12:00:00Z');
    expect(age('2026-11-22T11:57:00Z', now)).toBe('3 min. ago');
    expect(percent(0.256)).toBe('26%');
    expect(percent(null)).toBe('–');
  });
});
