// ui/src/components/components.test.tsx

import { render, screen } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import { HighlightedText } from './HighlightedText';
import { ScoreBars } from './ScoreBars';
import { VerdictTag } from './VerdictTag';

describe('HighlightedText', () => {
  const spans = [
    { start: 0, end: 3, weight: 0.0 },
    { start: 4, end: 9, weight: 0.5 },
  ];

  it('marks contributing words', () => {
    render(<HighlightedText text="you idiot" spans={spans} enabled />);
    const marked = screen.getByText('idiot');
    expect(marked.tagName).toBe('MARK');
    expect(marked).toHaveAttribute('data-level', '4');
  });

  it('renders plain text when off or not yet computed', () => {
    const { container, rerender } = render(
      <HighlightedText text="you idiot" spans={spans} enabled={false} />,
    );
    expect(container.querySelector('mark')).toBeNull();
    rerender(<HighlightedText text="you idiot" spans={null} enabled />);
    expect(container.querySelector('mark')).toBeNull();
    expect(screen.getByText('you idiot')).toBeInTheDocument();
  });
});

describe('ScoreBars and VerdictTag', () => {
  it('lists categories by score', () => {
    render(
      <ScoreBars
        scores={{ insult: 0.2, toxic: 0.9 }}
        thresholds={{ review: 0.35, block: 0.75 }}
      />,
    );
    const rows = screen.getAllByRole('listitem').map((li) => li.textContent);
    expect(rows).toEqual(['Toxic0.90', 'Insult0.20']);
  });

  it('explains an empty score set', () => {
    render(
      <ScoreBars scores={{}} thresholds={{ review: 0.35, block: 0.75 }} />,
    );
    expect(
      screen.getByText('No model scores for this item.'),
    ).toBeInTheDocument();
  });

  it('names the verdict', () => {
    render(<VerdictTag verdict="block" />);
    expect(screen.getByText('Block')).toBeInTheDocument();
  });
});
