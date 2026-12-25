// ui/src/lib/severity.ts
// One meaning per colour, everywhere: block, review, allow, escalated.

import type { ReviewState, Verdict } from '../api/types';

export interface Tone {
  label: string;
  /** Tailwind classes for text and fill, defined in index.css */
  text: string;
  fill: string;
  ring: string;
}

const VERDICTS: Record<Verdict | 'pending', Tone> = {
  block: {
    label: 'Block',
    text: 'text-block',
    fill: 'bg-block',
    ring: 'ring-block',
  },
  review_required: {
    label: 'Review',
    text: 'text-review',
    fill: 'bg-review',
    ring: 'ring-review',
  },
  allow: {
    label: 'Allow',
    text: 'text-allow',
    fill: 'bg-allow',
    ring: 'ring-allow',
  },
  pending: {
    label: 'Pending',
    text: 'text-muted',
    fill: 'bg-muted',
    ring: 'ring-muted',
  },
};

export function verdictTone(verdict: Verdict | 'pending'): Tone {
  return VERDICTS[verdict];
}

const STATES: Record<ReviewState, string> = {
  unreviewed: 'Not reviewed',
  escalated: 'Escalated to a supervisor',
  confirmed: 'Confirmed',
  overturned: 'Overturned',
};

export function stateLabel(state: ReviewState): string {
  return STATES[state];
}

const REASONS: Record<string, string> = {
  threshold: 'Model score',
  semantic_override: 'Similar to sanctioned content',
  incomplete_results: 'Some models did not answer in time',
};

export function reasonLabel(reason: string): string {
  return REASONS[reason] ?? reason;
}

/** "severe_toxic" -> "Severe toxic". */
export function categoryLabel(category: string | null): string {
  if (!category) return 'No category';
  const words = category.replace(/_/g, ' ');
  return words.charAt(0).toUpperCase() + words.slice(1);
}
