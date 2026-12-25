// ui/src/lib/highlight.ts
// Turn occlusion spans (character offsets + weight) into renderable segments.
// Only words that push towards the category are marked; intensity is the
// weight relative to the strongest word, bucketed so the eye can compare.

export interface Span {
  start: number;
  end: number;
  weight: number;
}

export interface Segment {
  text: string;
  /** 0 = plain text, 1..4 = increasing contribution. */
  level: 0 | 1 | 2 | 3 | 4;
  weight: number;
}

/** Below this share of the strongest weight a word is not marked. */
export const MIN_SHARE = 0.15;

export function segments(text: string, spans: Span[]): Segment[] {
  const positive = spans.filter(
    (s) =>
      s.weight > 0 && s.start >= 0 && s.end <= text.length && s.start < s.end,
  );
  const max = positive.reduce((m, s) => Math.max(m, s.weight), 0);
  const ordered = [...positive].sort((a, b) => a.start - b.start);
  const out: Segment[] = [];
  let cursor = 0;
  for (const span of ordered) {
    if (span.start < cursor) continue; // overlapping spans: keep the first
    if (span.start > cursor) {
      out.push({ text: text.slice(cursor, span.start), level: 0, weight: 0 });
    }
    const share = max > 0 ? span.weight / max : 0;
    const level: Segment['level'] =
      share < MIN_SHARE
        ? 0
        : share < 0.4
          ? 1
          : share < 0.65
            ? 2
            : share < 0.9
              ? 3
              : 4;
    out.push({
      text: text.slice(span.start, span.end),
      level,
      weight: span.weight,
    });
    cursor = span.end;
  }
  if (cursor < text.length)
    out.push({ text: text.slice(cursor), level: 0, weight: 0 });
  return out;
}
