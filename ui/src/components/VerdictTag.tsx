// ui/src/components/VerdictTag.tsx

import type { Verdict } from '../api/types';
import { verdictTone } from '../lib/severity';

export function VerdictTag({
  verdict,
  size = 'sm',
}: {
  verdict: Verdict | 'pending';
  size?: 'sm' | 'lg';
}) {
  const tone = verdictTone(verdict);
  return (
    <span
      className={`inline-flex items-center gap-1.5 font-bold ${tone.text} ${size === 'lg' ? 'text-lg' : 'text-sm'}`}
    >
      <span
        aria-hidden
        className={`inline-block h-2.5 w-2.5 rounded-full ${tone.fill}`}
      />
      {tone.label}
    </span>
  );
}
