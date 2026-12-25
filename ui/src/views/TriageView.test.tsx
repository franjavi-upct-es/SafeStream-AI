// ui/src/views/TriageView.test.tsx

import { act, render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import { ApiError, type Api } from '../api/client';
import type { DecisionItem } from '../api/types';
import { FakeSocket, item, me } from '../test/fixtures';
import { allowedIntents, TriageView } from './TriageView';

function fakeApi(items: DecisionItem[]) {
  const api = {
    queue: vi.fn(async () => ({ items, next_cursor: null })),
    decision: vi.fn(async (contentId: string) => {
      const found = items.find((i) => i.content_id === contentId);
      if (!found) throw new ApiError(404, 'no', null, null);
      return found;
    }),
    explanation: vi.fn(async (id: string) => ({
      decision_event_id: id,
      model: { name: 'nlp', version: 'rev1' },
      category: 'toxic',
      score: 0.5,
      spans: [{ start: 0, end: 4, weight: 0.3 }],
      truncated: false,
    })),
    review: vi.fn(async (body: { decisionEventId: string }) => ({
      review: { event_id: 'r1', action: 'confirm' },
      decision: {
        ...items.find((i) => i.event_id === body.decisionEventId)!,
        review_state: 'confirmed' as const,
      },
    })),
    mediaUrl: vi.fn(async () => 'blob:x'),
  };
  return api;
}

function renderTriage(api: ReturnType<typeof fakeApi>, who = me()) {
  return render(
    <TriageView
      api={api as unknown as Api}
      me={who}
      apiKey="ssk_k"
      streamOptions={{
        socketFactory: FakeSocket.factory,
        url: 'ws://t/ws/stream',
      }}
    />,
  );
}

describe('TriageView', () => {
  beforeEach(() => {
    FakeSocket.instances = [];
  });

  it('confirms with one key and moves on', async () => {
    const first = item({
      decision: 'block',
      effective_decision: 'block',
      content: {
        type: 'text',
        source: 'api',
        text: 'text one',
        media_url: null,
        occurred_at: null,
      },
    });
    const second = item({
      content: {
        type: 'text',
        source: 'api',
        text: 'text two',
        media_url: null,
        occurred_at: null,
      },
    });
    const api = fakeApi([first, second]);
    renderTriage(api);
    expect(
      await screen.findByText('Underlined words raised the toxic score most.'),
    ).toBeInTheDocument();
    expect(screen.getByText('text', { selector: 'mark' })).toBeInTheDocument();

    await userEvent.keyboard('c');
    await waitFor(() => expect(api.review).toHaveBeenCalledTimes(1));
    expect(api.review.mock.calls[0]?.[0]).toMatchObject({
      decisionEventId: first.event_id,
      action: 'confirm',
      expectedReviewId: null,
    });
    await waitFor(() =>
      expect(screen.queryAllByText('text one')).toHaveLength(0),
    );
    expect(screen.getAllByText('text two').length).toBeGreaterThan(0);
  });

  it('overturns with a note and navigates with j/k', async () => {
    const a = item();
    const b = item();
    const api = fakeApi([a, b]);
    renderTriage(api);
    await screen.findAllByText(a.content.text!);
    await userEvent.keyboard('j');
    await userEvent.keyboard('n');
    await userEvent.keyboard('not abusive');
    await userEvent.keyboard('{Escape}');
    await userEvent.keyboard('a');
    await waitFor(() => expect(api.review).toHaveBeenCalled());
    expect(api.review.mock.calls[0]?.[0]).toMatchObject({
      decisionEventId: b.event_id,
      action: 'overturn',
      finalDecision: 'allow',
      note: 'not abusive',
    });
  });

  it("shows someone else's review after a conflict", async () => {
    const a = item({ decision: 'block', effective_decision: 'block' });
    const api = fakeApi([a]);
    api.review.mockRejectedValueOnce(
      new ApiError(
        409,
        'changed',
        { message: 'changed', decision: { ...a, review_state: 'confirmed' } },
        null,
      ),
    );
    renderTriage(api);
    await screen.findAllByText(a.content.text!);
    await userEvent.keyboard('c');
    expect(await screen.findByRole('alert')).toHaveTextContent(
      'Someone else reviewed this item first',
    );
    expect(screen.getByText('You are up to date.')).toBeInTheDocument();
  });

  it('adds live decisions and drops items reviewed elsewhere', async () => {
    const a = item();
    const api = fakeApi([a]);
    renderTriage(api);
    await screen.findAllByText(a.content.text!);
    const socket = FakeSocket.latest();
    act(() => {
      socket.open();
      socket.receive({ type: 'ready' });
      socket.receive({
        type: 'decision',
        v: 1,
        data: {
          event_id: 'live-1',
          content_id: 'c-live',
          idempotency_key: 'c-live:1',
          decision: 'review_required',
          reason: 'threshold',
          category: 'insult',
          score: 0.4,
          content_type: 'text',
          source: 'api',
          preview: 'a live one',
          policy_version: 'p',
          decided_at: new Date().toISOString(),
        },
      });
    });
    expect(await screen.findByText('a live one')).toBeInTheDocument();
    act(() =>
      socket.receive({
        type: 'review',
        v: 1,
        data: {
          event_id: 'r-x',
          content_id: a.content_id,
          decision_event_id: a.event_id,
          action: 'confirm',
          final_decision: null,
          reviewer_role: 'auditor',
          occurred_at: new Date().toISOString(),
        },
      }),
    );
    await waitFor(() =>
      expect(screen.queryAllByText(a.content.text!)).toHaveLength(0),
    );
  });

  it('lets viewers read but not act', async () => {
    const a = item();
    const api = fakeApi([a]);
    renderTriage(api, me({ role: 'viewer', scopes: ['read'] }));
    expect(
      await screen.findByText('You can read the queue but not review it.'),
    ).toBeInTheDocument();
    await userEvent.keyboard('c');
    expect(api.review).not.toHaveBeenCalled();
    expect(screen.getByRole('alert')).toHaveTextContent(
      'Your role cannot review this item.',
    );
  });
});

describe('allowedIntents', () => {
  it("follows the gateway's review rules", () => {
    const auditor = me();
    const supervisor = me({ role: 'supervisor' });
    const blocked = item({ effective_decision: 'block' });
    expect(
      allowedIntents(auditor, blocked).map((i) => i.finalDecision ?? i.action),
    ).toEqual(['confirm', 'allow', 'escalate']);
    expect(
      allowedIntents(auditor, item({ review_state: 'escalated' })),
    ).toEqual([]);
    // review_required is resolved to allow or block, never confirmed.
    expect(
      allowedIntents(supervisor, item({ review_state: 'escalated' })).map(
        (i) => i.finalDecision,
      ),
    ).toEqual(['allow', 'block']);
    expect(
      allowedIntents(auditor, item()).map((i) => i.finalDecision ?? i.action),
    ).toEqual(['allow', 'block', 'escalate']);
  });
});

describe('queue filter', () => {
  it('switches to blocked items for spot checks', async () => {
    const blocked = item({ decision: 'block', effective_decision: 'block' });
    const api = fakeApi([blocked]);
    renderTriage(api);
    await screen.findAllByText(blocked.content.text!);
    expect(api.queue).toHaveBeenLastCalledWith(
      expect.objectContaining({ decision: ['review_required'] }),
    );
    await userEvent.click(screen.getByRole('button', { name: 'Blocked' }));
    await waitFor(() =>
      expect(api.queue).toHaveBeenLastCalledWith(
        expect.objectContaining({ decision: ['block'] }),
      ),
    );
    expect(
      screen.getByRole('button', { name: /Confirm block/ }),
    ).toBeInTheDocument();
  });
});
