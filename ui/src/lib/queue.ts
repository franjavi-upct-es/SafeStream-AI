// ui/src/lib/queue.ts
// The triage queue as the auditor sees it: the REST page, plus live
// decisions that belong in it, minus items someone else just reviewed.
// Pub/sub is at-most-once, so the REST queue stays the source of truth: it
// is reloaded on reconnect.

import type {
  DecisionItem,
  LiveDecision,
  LiveReview,
  ReviewState,
} from '../api/types';

export interface QueueFilter {
  states: ReviewState[];
  verdicts: DecisionItem['decision'][];
}

export const DEFAULT_FILTER: QueueFilter = {
  states: ['unreviewed', 'escalated'],
  verdicts: ['review_required'],
};

/** A live decision as a queue row, until its details are fetches. */
export function fromLive(live: LiveDecision): DecisionItem {
  return {
    event_id: live.event_id,
    content_id: live.content_id,
    idempotency_key: live.idempotency_key,
    decision: live.decision,
    effective_decision: live.decision,
    reason: live.reason as DecisionItem['reason'],
    category: live.category,
    score: live.score,
    scores: {},
    thresholds: { review: 0, block: 0 },
    semantic_match: null,
    policy_version: live.policy_version,
    model_versions: [],
    missing_workers: [],
    decided_at: live.decided_at,
    content: {
      type: live.content_type,
      source: live.source,
      text: live.preview,
      media_url: null,
      occurred_at: null,
    },
    review_state: 'unreviewed',
    latest_review: null,
    partial: true,
  };
}

export function addLive(
  queue: DecisionItem[],
  live: LiveDecision,
  filter: QueueFilter,
): DecisionItem[] {
  if (
    !filter.verdicts.includes(live.decision) ||
    !filter.states.includes('unreviewed')
  ) {
    return queue;
  }
  if (queue.some((item) => item.event_id === live.event_id)) return queue;
  return [...queue, fromLive(live)];
}

const STATE_OF: Record<LiveReview['action'], ReviewState> = {
  escalate: 'escalated',
  confirm: 'confirmed',
  overturn: 'overturned',
};

/** Apply someone's review: drop the item if it left the filter, else update it. */
export function applyReview(
  queue: DecisionItem[],
  review: LiveReview,
  filter: QueueFilter,
): DecisionItem[] {
  const state = STATE_OF[review.action];
  return queue.flatMap((item) => {
    if (item.event_id !== review.decision_event_id) return [item];
    if (item.latest_review?.event_id === review.event_id) return [item];
    if (!filter.states.includes(state)) return [];
    return [
      {
        ...item,
        review_state: state,
        effective_decision: review.final_decision ?? item.effective_decision,
        latest_review: {
          event_id: review.event_id,
          action: review.action,
          final_decision: review.final_decision,
          reviewer_role: review.reviewer_role,
          occurred_at: review.occurred_at,
        },
      },
    ];
  });
}

/** Replace an item with fresher data; drop it if it no longer matches. */
export function replace(
  queue: DecisionItem[],
  fresh: DecisionItem,
  filter: QueueFilter,
): DecisionItem[] {
  return queue.flatMap((item) => {
    if (item.event_id !== fresh.event_id) return [item];
    return filter.states.includes(fresh.review_state) ? [fresh] : [];
  });
}
