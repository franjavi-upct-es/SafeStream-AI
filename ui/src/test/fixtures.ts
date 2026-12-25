// ui/src/test/fixtures.ts
// Builders and fakes shared by the UI tests.

import type { DecisionItem, Me } from '../api/types';

let counter = 0;

export function item(overrides: Partial<DecisionItem> = {}): DecisionItem {
  counter += 1;
  const id = `00000000-0000-4000-8000-${String(counter).padStart(12, '0')}`;
  return {
    event_id: id,
    content_id: `c-${id}`,
    idempotency_key: `c-${id}:1`,
    decision: 'review_required',
    effective_decision: 'review_required',
    reason: 'threshold',
    category: 'toxic',
    score: 0.5,
    scores: { toxic: 0.5, insult: 0.2 },
    thresholds: { review: 0.35, block: 0.75 },
    semantic_match: null,
    policy_version: '2026.12.25',
    model_versions: [{ worker: 'nlp', name: 'toxic-bert', version: 'rev1' }],
    missing_workers: [],
    decided_at: new Date(Date.now() - 60_000).toISOString(),
    content: {
      type: 'text',
      source: 'api',
      text: `text number ${counter}`,
      media_url: null,
      occurred_at: null,
    },
    review_state: 'unreviewed',
    latest_review: null,
    ...overrides,
  };
}

export function me(overrides: Partial<Me> = {}): Me {
  return {
    id: 'me-1',
    name: 'Fran',
    scopes: ['read', 'audit'],
    role: 'auditor',
    rate_limit_per_minute: 600,
    ...overrides,
  };
}

/** A WebSocket stand-in the test drives by hand. */
export class FakeSocket {
  static instances: FakeSocket[] = [];
  sent: string[] = [];
  closedWith: number | null = null;
  onopen: (() => void) | null = null;
  onmessage: ((event: { data: string }) => void) | null = null;
  onclose: ((event: { code: number }) => void) | null = null;
  readonly url: string;

  constructor(url: string) {
    this.url = url;
    FakeSocket.instances.push(this);
  }

  send(data: string) {
    this.sent.push(data);
  }

  close(code = 1000) {
    this.closedWith = code;
  }

  // test helpers
  open() {
    this.onopen?.();
  }

  receive(message: unknown) {
    this.onmessage?.({ data: JSON.stringify(message) });
  }

  drop(code = 1006) {
    this.onclose?.({ code });
  }

  static latest(): FakeSocket {
    const socket = FakeSocket.instances.at(-1);
    if (!socket) throw new Error('no socket opened');
    return socket;
  }

  static factory = (url: string) => new FakeSocket(url) as unknown as WebSocket;
}
