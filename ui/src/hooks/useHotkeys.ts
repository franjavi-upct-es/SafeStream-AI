// ui/src/hooks/useHotkeys.ts

import { useEffect, useRef } from 'react';

import { commandFor, type Command } from '../lib/keys';

/** Route triage key presses to `handler`, ignoring typing in form fields. */
export function useHotkeys(
  handler: (command: Command) => void,
  enabled = true,
): void {
  const latest = useRef(handler);
  useEffect(() => {
    latest.current = handler;
  });
  useEffect(() => {
    if (!enabled) return;
    const onKey = (event: KeyboardEvent) => {
      const command = commandFor(event);
      if (command === null) return;
      event.preventDefault();
      latest.current(command);
    };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, [enabled]);
}
