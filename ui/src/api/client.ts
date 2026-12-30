// ui/src/api/client.ts
// Typed calls to the api-gateway. Every request goes to the page's own origin
// (nginx or the Vite dev server proxies /v1 to the gateway), so the UI holds
// no host names. The API key lives in sessionStorage and is sent as X-API-Key.

import type {
  DecisionItem,
  Explanation,
  Me,
  MetricsSummary,
  ModelHealth,
  QueuePage,
  ReviewAction,
  ReviewCreated,
  SearchResponse,
  Verdict,
} from './types';

export class ApiError extends Error {
  readonly status: number;
  readonly detail: unknown;
  readonly retryAfterS: number | null;

  constructor(
    status: number,
    message: string,
    detail: unknown,
    retryAfterS: number | null,
  ) {
    super(message);
    this.status = status;
    this.detail = detail;
    this.retryAfterS = retryAfterS;
  }
}

/** The fresh decision the gateway returns with a 409 (someone else reviewed it). */
export function conflictDecision(error: unknown): DecisionItem | null {
  if (!(error instanceof ApiError) || error.status !== 409) return null;
  const detail = error.detail as { decision?: DecisionItem } | null;
  return detail?.decision ?? null;
}

function messageFor(status: number, detail: unknown): string {
  if (typeof detail === 'string') return detail;
  if (detail && typeof detail === 'object' && 'message' in detail) {
    return String((detail as { message: unknown }).message);
  }
  if (status === 401) return 'This API key is not valid. Sign in again.';
  if (status === 429) return 'Too many requests. Wait a moment and try again.';
  return `The server answered ${status}.`;
}

export interface QueueQuery {
  state?: string[];
  decision?: Verdict[];
  contentType?: 'text' | 'image';
  order?: 'oldest' | 'newest';
  limit?: number;
  cursor?: string | null;
}

export interface ReviewRequest {
  decisionEventId: string;
  action: ReviewAction;
  finalDecision?: 'allow' | 'block';
  note?: string;
  expectedReviewId: string | null;
  reviewId: string;
}

export class Api {
  private readonly key: string;
  private readonly fetcher: typeof fetch;

  constructor(
    key: string,
    fetcher: typeof fetch = (...args) => fetch(...args),
  ) {
    this.key = key;
    this.fetcher = fetcher;
  }

  private async request<T>(path: string, init: RequestInit = {}): Promise<T> {
    const headers = new Headers(init.headers);
    headers.set('X-API-Key', this.key);
    if (init.body) headers.set('Content-Type', 'application/json');
    const response = await this.fetcher(path, {
      ...init,
      headers,
      credentials: 'omit',
    });
    if (!response.ok) {
      let detail: unknown;
      try {
        detail =
          ((await response.json()) as { detail?: unknown }).detail ?? null;
      } catch {
        detail = null;
      }
      const retry = response.headers.get('Retry-After');
      throw new ApiError(
        response.status,
        messageFor(response.status, detail),
        detail,
        retry ? Number(retry) : null,
      );
    }
    return (await response.json()) as T;
  }

  me(): Promise<Me> {
    return this.request('/v1/me');
  }

  queue(query: QueueQuery = {}): Promise<QueuePage> {
    const params = new URLSearchParams();
    if (query.state?.length) params.set('state', query.state.join(','));
    if (query.decision?.length)
      params.set('decision', query.decision.join(','));
    if (query.contentType) params.set('content_type', query.contentType);
    if (query.order) params.set('order', query.order);
    if (query.limit) params.set('limit', String(query.limit));
    if (query.cursor) params.set('cursor', query.cursor);
    const suffix = params.size ? `?${params.toString()}` : '';
    return this.request(`/v1/queue${suffix}`);
  }

  decision(contentId: string): Promise<DecisionItem> {
    return this.request(`/v1/decisions/${encodeURIComponent(contentId)}`);
  }

  explanation(
    decisionEventId: string,
    category?: string | null,
  ): Promise<Explanation> {
    const suffix = category ? `?category=${encodeURIComponent(category)}` : '';
    return this.request(
      `/v1/explanations/${encodeURIComponent(decisionEventId)}${suffix}`,
    );
  }

  review(body: ReviewRequest): Promise<ReviewCreated> {
    return this.request('/v1/reviews', {
      method: 'POST',
      body: JSON.stringify({
        decision_event_id: body.decisionEventId,
        action: body.action,
        final_decision: body.finalDecision ?? null,
        note: body.note || null,
        expected_review_id: body.expectedReviewId,
        review_id: body.reviewId,
      }),
    });
  }

  search(
    q: string,
    options: { limit?: number; decision?: string } = {},
  ): Promise<SearchResponse> {
    const params = new URLSearchParams({ q });
    if (options.limit) params.set('limit', String(options.limit));
    if (options.decision) params.set('decision', options.decision);
    return this.request(`/v1/search?${params.toString()}`);
  }

  metrics(windowMinutes: number): Promise<MetricsSummary> {
    return this.request(`/v1/metrics/summary?window_minutes=${windowMinutes}`);
  }

  /** Latest check of every model, and where each served model came from. */
  modelHealth(): Promise<ModelHealth> {
    return this.request('/v1/models');
  }

  /** The image behind a decision, as an object URL (revoke it when done). */
  async mediaUrl(path: string): Promise<string> {
    const response = await this.fetcher(path, {
      headers: { 'X-API-Key': this.key },
      credentials: 'omit',
    });
    if (!response.ok) {
      throw new ApiError(
        response.status,
        messageFor(response.status, null),
        null,
        null,
      );
    }
    return URL.createObjectURL(await response.blob());
  }
}

const STORAGE_KEY = 'safestream.apiKey';

/** Session-scoped key storage: gone when the tab closes. */
export const keyStore = {
  load(): string | null {
    try {
      return sessionStorage.getItem(STORAGE_KEY);
    } catch {
      return null;
    }
  },
  save(key: string): void {
    try {
      sessionStorage.setItem(STORAGE_KEY, key);
    } catch {
      /* private mode: the key lives only in memory */
    }
  },
  clear(): void {
    try {
      sessionStorage.removeItem(STORAGE_KEY);
    } catch {
      /* nothing stored */
    }
  },
};
