// ui/src/api/types.ts
// Shapes of the api-gateway responses (services/api-gateway/api_gateway/models.py).

export type Verdict = 'allow' | 'review_required' | 'block';
export type ReviewState =
  | 'unreviewed'
  | 'escalated'
  | 'confirmed'
  | 'overturned';
export type ReviewAction = 'confirm' | 'overturn' | 'escalate';
export type Role = 'viewer' | 'auditor' | 'supervisor' | 'admin';

export interface Me {
  id: string;
  name: string;
  scopes: string[];
  role: Role | null;
  rate_limit_per_minute: number;
}

export interface ReviewSummary {
  event_id: string;
  action: ReviewAction;
  final_decision: Verdict | null;
  reviewer_role: Role;
  occurred_at: string;
}

export interface DecisionItem {
  event_id: string;
  content_id: string;
  idempotency_key: string;
  decision: Verdict;
  effective_decision: Verdict;
  reason: 'threshold' | 'semantic_override' | 'incomplete_results';
  category: string | null;
  score: number | null;
  scores: Record<string, number>;
  thresholds: { review: number; block: number };
  semantic_match: {
    content_id: string;
    similarity: number;
    category: string;
  } | null;
  policy_version: string;
  model_versions: { worker: string; name: string; version: string }[];
  missing_workers: string[];
  decided_at: string;
  content: {
    type: 'text' | 'image';
    source: string | null;
    text: string | null;
    media_url: string | null;
    occurred_at: string | null;
  };
  review_state: ReviewState;
  latest_review: ReviewSummary | null;
  /** UI only: a row built from a live message, details not fetched yet. */
  partial?: boolean;
}

export interface QueuePage {
  items: DecisionItem[];
  next_cursor: string | null;
}

export interface Explanation {
  decision_event_id: string;
  model: { name: string; version: string };
  category: string;
  score: number;
  spans: { start: number; end: number; weight: number }[];
  truncated: boolean;
}

export interface SearchResult {
  content_id: string;
  similarity: number;
  decision: Verdict | 'pending';
  category: string | null;
  source: string;
  content_type: string;
  created_at: string;
  policy_version: string | null;
}

export interface SearchResponse {
  query: string;
  model: { name: string; version: string };
  took_ms: number;
  results: SearchResult[];
}

export interface ReviewCreated {
  review: { event_id: string; action: ReviewAction };
  decision: DecisionItem;
}

export interface MetricsSummary {
  window_minutes: number;
  decisions: {
    total: number;
    by_decision: Partial<Record<Verdict, number>>;
    by_reason: Record<string, number>;
  };
  reviews: {
    total: number;
    by_action: Partial<Record<ReviewAction, number>>;
    overturn_rate: number | null;
  };
  queue: { unreviewed: number; escalated: number };
  latency_ms: Record<
    string,
    { count: number; p50: number | null; p95: number | null }
  >;
  models: {
    worker: string;
    name: string;
    version: string;
    results: number;
    inference_p95_ms: number | null;
  }[];
  policies: { version: string; decisions: number }[];
}

export interface FeatureDrift {
  /** `score:<category>` for a model output, anything else for an input. */
  feature: string;
  psi: number;
  ks: number;
  p_value: number;
  status: 'stable' | 'moderate' | 'major';
}

export interface ConfusionCounts {
  tp: number;
  fp: number;
  fn: number;
  tn: number;
  precision: number | null;
  recall: number | null;
  f1: number | null;
}

export interface ModelReport {
  worker: string;
  model_name: string;
  model_version: string;
  recommendation: 'none' | 'investigate' | 'retrain';
  reasons: string[];
  drift: FeatureDrift[];
  /** Per category; `any` covers all of them. Absent without ground truth. */
  evaluation: { labelled: number; any?: ConfusionCounts };
  created_at: string;
}

export interface ModelHealth {
  reports: ModelReport[];
  models: {
    worker: string;
    name: string;
    version: string;
    uri: string;
    revision: string | null;
    first_served_at: string;
  }[];
}

/** Live messages from WS /ws/stream (safestream_common/fanout.py). */
export interface LiveDecision {
  event_id: string;
  content_id: string;
  idempotency_key: string;
  decision: Verdict;
  reason: string;
  category: string | null;
  score: number | null;
  content_type: 'text' | 'image';
  source: string | null;
  preview: string | null;
  policy_version: string;
  decided_at: string;
}

export interface LiveReview {
  event_id: string;
  content_id: string;
  decision_event_id: string;
  action: ReviewAction;
  final_decision: Verdict | null;
  reviewer_role: Role;
  occurred_at: string;
}

export type LiveMessage =
  | { type: 'decision'; v: 1; data: LiveDecision }
  | { type: 'review'; v: 1; data: LiveReview };
