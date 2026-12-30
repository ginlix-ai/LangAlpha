import { describe, expect, it, vi } from 'vitest';
import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { BotMakersSetting } from '../BotMakersSetting';

describe('BotMakersSetting', () => {
  it('lets a manager pick managers only', async () => {
    const onChange = vi.fn();
    render(<BotMakersSetting value="members" canManage onChange={onChange} />);
    expect(screen.getByRole('radio', { name: /Members/ })).toBeChecked();
    await userEvent.click(screen.getByRole('radio', { name: /Managers only/ }));
    expect(onChange).toHaveBeenCalledWith('managers');
  });

  it('lets a manager go back to members', async () => {
    const onChange = vi.fn();
    render(<BotMakersSetting value="managers" canManage onChange={onChange} />);
    expect(screen.getByRole('radio', { name: /Managers only/ })).toBeChecked();
    await userEvent.click(screen.getByRole('radio', { name: /Members/ }));
    expect(onChange).toHaveBeenCalledWith('members');
  });

  it('shows anyone else the choice as text, with nothing to change', () => {
    render(<BotMakersSetting value="managers" canManage={false} onChange={vi.fn()} />);
    expect(screen.getByText('Who can make bots here')).toBeInTheDocument();
    expect(screen.getByText('Managers only')).toBeInTheDocument();
    expect(screen.getByText('Only managers make bots here. Bots already made stay.')).toBeInTheDocument();
    expect(screen.queryByRole('radio')).toBeNull();
  });
});
