import { describe, expect, it, vi } from 'vitest';
import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemberBotsSetting } from '../MemberBotsSetting';

describe('MemberBotsSetting', () => {
  it('lets a manager let members bring their bots', async () => {
    const onChange = vi.fn();
    render(<MemberBotsSetting on={false} canManage onChange={onChange} />);
    const sw = screen.getByRole('switch', { name: /Members can bring their bots/ });
    expect(sw).not.toBeChecked();
    expect(sw).toHaveAccessibleDescription(/Each person chooses which of their own bots to add/);
    await userEvent.click(sw);
    expect(onChange).toHaveBeenCalledWith(true);
  });

  it('lets a manager turn it off', async () => {
    const onChange = vi.fn();
    render(<MemberBotsSetting on canManage onChange={onChange} />);
    await userEvent.click(screen.getByRole('switch'));
    expect(onChange).toHaveBeenCalledWith(false);
  });

  it('shows a member the state without letting them change it', () => {
    render(<MemberBotsSetting on canManage={false} onChange={vi.fn()} />);
    const sw = screen.getByRole('switch');
    expect(sw).toBeChecked();
    expect(sw).toBeDisabled();
  });
});
