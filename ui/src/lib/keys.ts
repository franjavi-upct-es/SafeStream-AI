// ui/src/lib/keys.ts
// The triage keyboard map. One table drives both the handler and the help
// overlay, so they cannot drift apart.

export type Command =
  | 'next'
  | 'previous'
  | 'confirm'
  | 'overturn-allow'
  | 'overturn-block'
  | 'escalate'
  | 'toggle-highlight'
  | 'reveal-image'
  | 'focus-note'
  | 'reload'
  | 'help';

export interface Binding {
  keys: string[];
  command: Command;
  description: string;
}

export const BINDINGS: Binding[] = [
  { keys: ['j', 'ArrowDown'], command: 'next', description: 'Next item' },
  { keys: ['k', 'ArrowUp'], command: 'previous', description: 'Previous item' },
  {
    keys: ['c'],
    command: 'confirm',
    description: 'Confirm the verdict in force (allow or block)',
  },
  { keys: ['a'], command: 'overturn-allow', description: 'Overturn to allow' },
  { keys: ['b'], command: 'overturn-block', description: 'Overturn to block' },
  { keys: ['e'], command: 'escalate', description: 'Escalate to a supervisor' },
  {
    keys: ['n'],
    command: 'focus-note',
    description: 'Write a note for the next action',
  },
  {
    keys: ['h'],
    command: 'toggle-highlight',
    description: 'Show or hide word highlighting',
  },
  {
    keys: ['v'],
    command: 'reveal-image',
    description: 'Reveal or blur the image',
  },
  { keys: ['r'], command: 'reload', description: 'Reload the queue' },
  { keys: ['?'], command: 'help', description: 'Show these shortcuts' },
];

const LOOKUP = new Map(
  BINDINGS.flatMap((b) => b.keys.map((k) => [k, b.command] as const)),
);

/** The command for a key press, or null (typing in a field, modifiers...). */
export function commandFor(
  event: Pick<
    KeyboardEvent,
    'key' | 'ctrlKey' | 'metaKey' | 'altKey' | 'target'
  >,
): Command | null {
  if (event.ctrlKey || event.metaKey || event.altKey) return null;
  const target = event.target as HTMLElement | null;
  if (
    target &&
    (target.isContentEditable ||
      ['INPUT', 'TEXTAREA', 'SELECT'].includes(target.tagName))
  ) {
    return null;
  }
  return LOOKUP.get(event.key) ?? null;
}
