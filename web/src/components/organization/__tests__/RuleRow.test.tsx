/**
 * A rule row's action runs with no arguments: `requestModelPicker` is one,
 * and a click event handed on would read as its follow-up.
 */
import { describe, it, expect, vi } from 'vitest';
import { fireEvent, render } from '@testing-library/react';
import { RuleRow } from '../RuleRow';

describe('RuleRow', () => {
  it('runs its action with nothing from the click', () => {
    const onPress = vi.fn();
    const { getByRole } = render(<RuleRow title="Limit" body="Pick another." action={{ label: 'Choose', onPress }} />);
    fireEvent.click(getByRole('button', { name: 'Choose' }));
    expect(onPress).toHaveBeenCalledWith();
  });
});
