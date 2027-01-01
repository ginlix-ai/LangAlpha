import { describe, expect, it, vi } from 'vitest';
import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { SwitchRow } from '../SwitchRow';

const copy = { label: 'Members can bring their bots', description: 'Each person chooses their own.' };

describe('SwitchRow', () => {
  it.each([{ on: true }, { on: false }])('turns from on: $on', async ({ on }) => {
    const onChange = vi.fn();
    render(<SwitchRow {...copy} checked={on} onChange={onChange} />);
    const sw = screen.getByRole('switch', { name: /Members can bring their bots/ });
    if (on) expect(sw).toBeChecked();
    else expect(sw).not.toBeChecked();
    expect(sw).toHaveAccessibleDescription(copy.description);
    await userEvent.click(sw);
    expect(onChange).toHaveBeenCalledWith(!on);
  });

  it('shows its state while it cannot be changed', () => {
    render(<SwitchRow {...copy} checked disabled onChange={vi.fn()} />);
    const sw = screen.getByRole('switch');
    expect(sw).toBeChecked();
    expect(sw).toBeDisabled();
  });
});
