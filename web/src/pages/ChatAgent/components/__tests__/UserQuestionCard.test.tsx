/** What an answered question shows as picked, read back from the one string the answer is kept as. */
import { describe, expect, it } from 'vitest';
import { fireEvent, render, screen } from '@testing-library/react';
import UserQuestionCard from '../UserQuestionCard';

function answered(options: string[], answer: string, allow_multiple = false) {
  render(<UserQuestionCard questionData={{ question: 'Which?', options, allow_multiple, status: 'answered', answer }} />);
  fireEvent.click(screen.getByRole('button', { name: /Which|nswered/ }));
  return {
    picked: options.filter((option) => screen.getAllByText(option, { selector: 'span.tracking-wide' })[0].previousElementSibling?.querySelector('svg')),
    custom: screen.queryByText('Custom:') !== null,
  };
}

describe('an answered question', () => {
  it.each<[string, string[], string, boolean, string[], boolean]>([
    ['an option with a comma', ['Yes, include dividends', 'No'], 'Yes, include dividends', false, ['Yes, include dividends'], false],
    ['several options, one with a comma', ['A, B', 'C', 'D'], 'C, A, B', true, ['A, B', 'C'], false],
    ['an option the question lists twice', ['A', 'A', 'B'], 'A, B', true, ['A', 'A', 'B'], false],
    ['an answer that reads as two different picks', ['A', 'B', 'A, B'], 'A, B', true, [], true],
    ['typed words that start like an option', ['A', 'B'], 'A, but only this year', true, [], true],
    ['typed words that list options of a single choice', ['A', 'B'], 'A, B', false, [], true],
  ])('shows %s', (_what, options, answer, multiple, picked, custom) => {
    expect(answered(options, answer, multiple)).toEqual({ picked, custom });
  });
});
