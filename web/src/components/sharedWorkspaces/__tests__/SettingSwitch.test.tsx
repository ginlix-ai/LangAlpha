import { describe, expect, it, vi } from 'vitest';
import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { SettingSwitch } from '../SettingSwitch';

const copy = { label: 'Members can bring their bots', description: 'Each person chooses their own.' };

describe('SettingSwitch', () => {
  it.each([{ on: true }, { on: false }])('lets a manager turn it from on: $on', async ({ on }) => {
    const onChange = vi.fn();
    render(<SettingSwitch {...copy} on={on} canManage onChange={onChange} />);
    const sw = screen.getByRole('switch', { name: /Members can bring their bots/ });
    if (on) expect(sw).toBeChecked();
    else expect(sw).not.toBeChecked();
    expect(sw).toHaveAccessibleDescription(copy.description);
    await userEvent.click(sw);
    expect(onChange).toHaveBeenCalledWith(!on);
  });

  it('shows a member the state without letting them change it', () => {
    render(<SettingSwitch {...copy} on canManage={false} onChange={vi.fn()} />);
    const sw = screen.getByRole('switch');
    expect(sw).toBeChecked();
    expect(sw).toBeDisabled();
  });
});
