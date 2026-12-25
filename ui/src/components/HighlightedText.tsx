// ui/src/components/HighlightedText.tsx

import { segments, type Span } from '../lib/highlight';

interface Props {
  text: string;
  spans: Span[] | null;
  enabled: boolean;
}

export function HighlightedText({ text, spans, enabled }: Props) {
  if (!enabled || !spans) {
    return (
      <p className="whitespace-pre-wrap text-xl leading-relaxed">{text}</p>
    );
  }
  return (
    <p className="whitespace-pre-wrap text-xl leading-relaxed">
      {segments(text, spans).map((segment, i) =>
        segment.level === 0 ? (
          <span key={i}>{segment.text}</span>
        ) : (
          <mark
            key={i}
            className={`hl hl-${segment.level} bg-transparent text-inherit`}
            title={`Raises the score by ${segment.weight.toFixed(3)}`}
            data-level={segment.level}
          >
            {segment.text}
          </mark>
        ),
      )}
    </p>
  );
}
