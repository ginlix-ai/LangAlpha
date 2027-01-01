/**
 * Step 2 held while another change runs on Home's computer: it says that
 * change, rather than offering a resize the server would refuse.
 */
import { describe, expect, it, vi } from 'vitest';
import { fireEvent, screen } from '@testing-library/react';

import { renderWithProviders } from '@/test/utils';
import type { ClaudeCodeSteps as Steps } from '@/hooks/useClaudeCodeSteps';

const power = vi.hoisted(() => vi.fn());
vi.mock('@/pages/ChatAgent/hooks/useComputerActions', () => ({
  useMachinePower: (id: string) => ({ power: (action: string) => power(id, action), powerBusy: false, error: null }),
}));
vi.mock('@/pages/ChatAgent/hooks/useComputers', () => ({
  useComputerProviders: () => ({}),
  useComputerStatusFanout: () => {},
}));

vi.mock('@/hooks/useClaudeCode', () => ({
  useClaudeCodeStatus: () => ({ email: null }),
  useClaudeCodeSetup: () => ({ setup: { on: true } }),
}));

vi.mock('@/hooks/useTurnOnClaudeCode', () => ({ useTurnOnClaudeCode: () => ({ pending: false }) }));
vi.mock('@/components/modelAccess/useTokenConsent', () => ({
  useTokenConsent: () => ({
    routes: { start: async () => ({ authorize_url: 'https://claude.ai/oauth', expires_at: new Date(Date.now() + 60_000).toISOString() }) },
    waiting: false,
  }),
}));

import { ClaudeCodeSteps } from '../modelAccess/ClaudeCodeSteps';

const steps: Steps = {
  status: 'pending',
  next: 'medium',
  home: null,
  plan: null,
  size: 'performance',
  largest: 'max',
  medium: {
    state: 'locked',
    change: { target_tier: 'standard', from_tier: 'performance', state: 'in_progress', started_at: '2026-11-19T00:00:00Z' },
  },
  token: { state: 'locked' },
};

describe('ClaudeCodeSteps during a size change', () => {
  it('holds step 2 and names the change running', () => {
    renderWithProviders(<ClaudeCodeSteps steps={steps} onOwnComputer={() => {}} />);
    expect(screen.getByText('Changing spec to Small…')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /Back up and change/ })).toBeNull();
  });

  it('restores an in-progress sign-in after the computer is ready again', async () => {
    const ready: Steps = { ...steps, next: 'token', medium: { state: 'done', change: null }, token: { state: 'active' } };
    const show = (current: Steps) => <ClaudeCodeSteps steps={current} onOwnComputer={() => {}} />;
    const view = renderWithProviders(show(ready));
    fireEvent.click(screen.getByRole('button', { name: 'Sign in with Claude' }));
    const code = await screen.findByLabelText('Code from Claude');
    fireEvent.change(code, { target: { value: 'pending-code' } });
    view.rerender(show(steps));
    expect(code).not.toBeVisible();
    const stopped = {
      ...ready,
      home: { computer_id: 'home', status: 'stopped', resource_tier: 'performance' } as Steps['home'],
      token: { state: 'locked' as const },
    };
    view.rerender(show(stopped));
    fireEvent.click(screen.getByRole('button', { name: 'Start' }));
    expect(power).toHaveBeenCalledWith('home', 'start');
    expect(code).not.toBeVisible();
    view.rerender(show({ ...stopped, home: { ...stopped.home, status: 'starting' } as Steps['home'] }));
    expect(screen.getByRole('button', { name: 'Starting' })).toBeDisabled();

    // The start request succeeded, then the status stream reported failure.
    const failure = { code: 'start_failed', message: 'The computer took too long to start.', remedy: 'retry', at: '2026-11-19T00:01:00Z' };
    const failed = { ...stopped.home, status: 'error', start_failure: failure };
    view.rerender(show({ ...stopped, home: failed as Steps['home'] }));
    expect(screen.getByRole('alert')).toHaveTextContent(failure.message);
    fireEvent.click(screen.getByRole('button', { name: 'Start' }));
    expect(power).toHaveBeenCalledTimes(2);
    view.rerender(show({ ...stopped, home: { ...failed, status: 'starting' } as Steps['home'] }));
    expect(screen.queryByRole('alert')).toBeNull();
    view.rerender(show(ready));
    expect(screen.getByLabelText('Code from Claude')).toHaveValue('pending-code');
  });
});
