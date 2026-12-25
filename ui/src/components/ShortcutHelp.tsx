// ui/src/components/ShortcutHelp.tsx

import { useEffect, useRef } from 'react';

import { BINDINGS } from '../lib/keys';

export function ShortcutHelp({
  open,
  onClose,
}: {
  open: boolean;
  onClose: () => void;
}) {
  const ref = useRef<HTMLDialogElement>(null);
  useEffect(() => {
    const dialog = ref.current;
    if (!dialog) return;
    if (open && !dialog.open) dialog.showModal?.();
    if (!open && dialog.open) dialog.close?.();
  }, [open]);
  return (
    <dialog
      ref={ref}
      onClose={onClose}
      aria-label="Keyboard shortcuts"
      className="m-auto rounded-xl bg-panel p-6 text-ink backdrop:bg-black/60"
    >
      <h2 className="mb-4 text-lg font-bold">Keyboard shortcuts</h2>
      <dl className="grid grid-cols-[auto_1fr] gap-x-6 gap-y-2">
        {BINDINGS.map((b) => (
          <div key={b.command} className="contents">
            <dt className="flex gap-1">
              {b.keys.map((k) => (
                <kbd key={k} className="rounded bg-raised px-1.5 text-sm">
                  {k === 'ArrowDown' ? '↓' : k === 'ArrowUp' ? '↑' : k}
                </kbd>
              ))}
            </dt>
            <dd className="text-muted">{b.description}</dd>
          </div>
        ))}
      </dl>
      <button
        type="button"
        onClick={onClose}
        className="mt-6 rounded-md bg-raised px-3 py-1.5"
      >
        Close
      </button>
    </dialog>
  );
}
