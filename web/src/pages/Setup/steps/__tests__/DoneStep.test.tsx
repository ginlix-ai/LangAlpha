/**
 * The setup wizard's last screen offers the investing profile next, unless a
 * page that sent the user into setup is waiting for them back: the profile
 * ends in the app, so that page would never be returned to.
 */
import { afterEach, describe, expect, it, vi } from 'vitest';
import { screen, waitFor } from '@testing-library/react';
import { renderWithProviders } from '@/test/utils';
import { SETUP_RETURN_KEY } from '@/lib/setupReturn';

vi.mock('@/config/supportLinks', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/config/supportLinks')>()),
  PLATFORM_URL: '/account',
}));
vi.mock('@/hooks/usePreferences', () => ({ usePreferences: () => ({ preferences: {} }) }));
vi.mock('@/hooks/useApiKeys', () => ({ useApiKeys: () => ({ apiKeys: null }) }));
const connected = vi.hoisted(() => ({ providers: {} as Record<string, string>, claudeCode: null as object | null }));
vi.mock('@/api/oauth', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/oauth')>()),
  getOAuthStatus: async (provider: string) => {
    const state = connected.providers[provider];
    if (state === 'unreadable') throw new Error('Network Error');
    return { connected: !!state, state };
  },
}));
vi.mock('@/api/model', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/model')>()),
  getClaudeCodeSetup: async () => connected.claudeCode,
}));
vi.mock('@/components/model/useModelSlotCopy', () => ({
  useModelSlotCopy: () => ({ default: { summary: 'Default model' }, background: { summary: 'Background model' } }),
}));
vi.mock('@/pages/Onboarding/welcome/useWelcomeOffer', () => ({ useWelcomeOffer: () => ({ open: vi.fn() }) }));

import { SUBSCRIPTIONS } from '@/api/oauth';
import DoneStep from '../DoneStep';

const renderDone = () =>
  renderWithProviders(<DoneStep />);

afterEach(() => {
  sessionStorage.clear();
  Object.assign(connected, { providers: {}, claudeCode: null });
});

describe('DoneStep', () => {
  it('names a connected subscription, and leaves out one waiting to be signed in again', async () => {
    connected.providers = { [SUBSCRIPTIONS[0].provider]: 'connected', [SUBSCRIPTIONS[1].provider]: 'needs_reauth' };
    const { queryClient } = renderDone();
    expect(await screen.findByText(SUBSCRIPTIONS[0].name)).toBeInTheDocument();
    await waitFor(() => expect(queryClient.isFetching()).toBe(0));
    expect(screen.getByText(SUBSCRIPTIONS[0].name)).toBeInTheDocument();
  });

  it('says nothing is configured only once every connection has been read', async () => {
    connected.providers = { [SUBSCRIPTIONS[0].provider]: 'unreadable' };
    const { queryClient } = renderDone();
    expect(screen.queryByText('Not configured')).toBeNull();
    await waitFor(() => expect(queryClient.isFetching()).toBe(0));
    expect(screen.queryByText('Not configured')).toBeNull();
  });

  it('says so when nothing is connected', async () => {
    renderDone();
    expect(await screen.findByText('Not configured')).toBeInTheDocument();
  });

  it('names Claude Code once it is connected', async () => {
    connected.claudeCode = { on: true, state: 'connected', computers: [] };
    renderDone();
    expect(await screen.findByText('Claude Code')).toBeInTheDocument();
  });

  it('offers the investing profile with no return kept', () => {
    renderDone();
    expect(screen.getByRole('button', { name: 'Set up investing profile' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Go to Dashboard' })).toBeInTheDocument();
  });

  it('leaves the profile out while a return is kept, and continues back to it', () => {
    sessionStorage.setItem(
      SETUP_RETURN_KEY,
      JSON.stringify({ url: `${window.location.origin}/account/onboarding/models`, at: Date.now() }),
    );
    renderDone();
    expect(screen.queryByRole('button', { name: 'Set up investing profile' })).toBeNull();
    expect(screen.getByRole('button', { name: 'Continue' })).toBeInTheDocument();
  });
});
