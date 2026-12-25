// ui/src/components/ScoreBars.tsx
// Every category score as a bar, with the review and block thresholds marked,
// so an auditor sees how close a call was.

import { categoryLabel } from '../lib/severity';

interface Props {
  scores: Record<string, number>;
  thresholds: { review: number; block: number };
  highlight?: string | null;
}

export function ScoreBars({ scores, thresholds, highlight }: Props) {
  const rows = Object.entries(scores).sort((a, b) => b[1] - a[1]);
  if (rows.length === 0)
    return <p className="text-sm text-muted">No model scores for this item.</p>;
  return (
    <ul className="space-y-1.5" aria-label="Model scores">
      {rows.map(([category, score]) => {
        const tone =
          score >= thresholds.block
            ? 'bg-block'
            : score >= thresholds.review
              ? 'bg-review'
              : 'bg-allow';
        return (
          <li
            key={category}
            className="grid grid-cols-[9rem_1fr_3rem] items-center gap-3 text-sm"
          >
            <span
              className={category === highlight ? 'font-bold' : 'text-muted'}
            >
              {categoryLabel(category)}
            </span>
            <span className="relative h-2 rounded-sm bg-raised">
              <span
                className={`absolute inset-y-0 left-0 rounded-sm ${tone}`}
                style={{ width: `${score * 100}%` }}
              />
              <span
                aria-hidden
                className="absolute -inset-y-1 w-px bg-review/70"
                style={{ left: `${thresholds.review * 100}%` }}
              />
              <span
                aria-hidden
                className="absolute -inset-y-1 w-px bg-block/70"
                style={{ left: `${thresholds.block * 100}%` }}
              />
            </span>
            <span className="text-right">{score.toFixed(2)}</span>
          </li>
        );
      })}
    </ul>
  );
}
