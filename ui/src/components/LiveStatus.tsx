// ui/src/components/LiveStatus.tsx

import type { StreamStatus } from '../hooks/useStream';

const TEXT: Record<StreamStatus, string> = {
  connecting: 'Connecting to the live stream',
  live: 'Live',
  reconnecting: 'Reconnecting; the queue reloads when back',
  refused: 'Live stream refused this key',
};

export function LiveStatus({ status }: { status: StreamStatus }) {
  const dot =
    status === 'live'
      ? 'bg-allow'
      : status === 'refused'
        ? 'bg-block'
        : 'bg-review';
  return (
    <span role="status" className="flex items-center gap-2 text-sm text-muted">
      <span aria-hidden className={`h-2 w-2 rounded-full ${dot}`} />
      {TEXT[status]}
    </span>
  );
}
