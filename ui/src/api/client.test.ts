// ui/src/api/client.test.ts

import { describe, expect, it, vi } from 'vitest';

import { item } from '../test/fixtures';
import { Api, ApiError, conflictDecision } from './client';

function respond(
  status: number,
  body: unknown,
  headers: Record<string, string> = {},
) {
  return vi.fn(
    async () => new Response(JSON.stringify(body), { status, headers }),
  );
}

describe('Api', () => {
  it('sends the key and never cookies', async () => {
    const fetcher = respond(200, { name: 'fran' });
    await new Api('ssk_key', fetcher).me();
    const [path, init] = fetcher.mock.calls[0] as unknown as [
      string,
      RequestInit,
    ];
    expect(path).toBe('/v1/me');
    expect(new Headers(init.headers).get('X-API-Key')).toBe('ssk_key');
    expect(init.credentials).toBe('omit');
  });

  it('builds queue queries', async () => {
    const fetcher = respond(200, { items: [], next_cursor: null });
    await new Api('k', fetcher).queue({
      state: ['unreviewed', 'escalated'],
      decision: ['review_required'],
      cursor: 'abc',
      limit: 20,
    });
    const [path] = fetcher.mock.calls[0] as unknown as [string];
    expect(path).toBe(
      '/v1/queue?state=unreviewed%2Cescalated&decision=review_required&limit=20&cursor=abc',
    );
  });

  it("posts reviews in the gateway's shape", async () => {
    const fetcher = respond(201, { review: {}, decision: item() });
    await new Api('k', fetcher).review({
      decisionEventId: 'd',
      action: 'overturn',
      finalDecision: 'allow',
      note: '',
      expectedReviewId: null,
      reviewId: 'r',
    });
    const [, init] = fetcher.mock.calls[0] as unknown as [string, RequestInit];
    expect(JSON.parse(init.body as string)).toEqual({
      decision_event_id: 'd',
      action: 'overturn',
      final_decision: 'allow',
      note: null,
      expected_review_id: null,
      review_id: 'r',
    });
  });

  it('turns errors into ApiError with detail and Retry-After', async () => {
    const api = new Api(
      'k',
      respond(429, { detail: 'rate limit exceeded' }, { 'Retry-After': '7' }),
    );
    const error = await api.me().catch((e: unknown) => e);
    expect(error).toBeInstanceOf(ApiError);
    expect((error as ApiError).status).toBe(429);
    expect((error as ApiError).retryAfterS).toBe(7);
    expect((error as ApiError).message).toBe('rate limit exceeded');
  });

  it('exposes the fresh decision of a 409', async () => {
    const fresh = item({ review_state: 'confirmed' });
    const api = new Api(
      'k',
      respond(409, { detail: { message: 'changed', decision: fresh } }),
    );
    const error = await api.me().catch((e: unknown) => e);
    expect(conflictDecision(error)).toEqual(fresh);
    expect(conflictDecision(new Error('x'))).toBeNull();
  });
});
