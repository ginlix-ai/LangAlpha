/**
 * "Let others call my bots" in the Agent panel: drawn only where bots in
 * shared workspaces are on, off unless the key is an explicit true, writing
 * its one key alone, and held off with the reason while the organization or
 * the deployment keeps bots to their owners.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { render, screen, fireEvent, waitFor } from '@testing-library/react';
import '@testing-library/jest-dom';
import type { AccountPolicy } from '@/types/api';

vi.mock('react-i18next', () => ({
  useTranslation: () => ({ t: (key: string) => key }),
}));

const h = vi.hoisted(() => ({
  featureOn: true,
  preferences: {} as Record<string, unknown>,
  policy: null as AccountPolicy | null,
  mutateAsync: vi.fn(async (_payload: unknown) => ({})),
}));

vi.mock('@/hooks/useFeatures', () => ({
  useFeatureEnabled: (key: string) => key === 'bots_in_shared_workspaces' && h.featureOn,
}));
vi.mock('@/hooks/usePreferences', () => ({
  usePreferences: () => ({ preferences: h.preferences, isLoading: false, isLoaded: true }),
}));
vi.mock('@/hooks/useAccount', () => ({ useAccount: () => ({ policy: h.policy }) }));
const mutation = { mutateAsync: h.mutateAsync };
vi.mock('@/hooks/useUpdatePreferences', () => ({ useUpdatePreferences: () => mutation }));
vi.mock('@/hooks/useModels', () => ({ useModels: () => ({ models: null }) }));
vi.mock('../components/SearchProviderSelect', () => ({ SearchProviderSelect: () => null }));
vi.mock('@/hooks/useSearchTierAllows', () => ({ useSearchTierAllows: () => () => true }));
vi.mock('@/components/ui/use-toast', () => ({ useToast: () => ({ toast: vi.fn() }) }));
vi.mock('../AutoApproveSettings', () => ({ AutoApproveSettings: () => null }));
vi.mock('../OutputFormatRanking', () => ({ OutputFormatRanking: () => null }));

import { AgentPanel } from '../AgentPanel';

const LABEL = 'settings:othersCallBots';

const restricted = (setBy: 'organization' | 'deployment'): AccountPolicy => ({
  models: { allowed: null },
  own_model_access: { api_keys: true, subscriptions: true },
  public_links: true,
  trading: true,
  own_machines: true,
  user_connectors: true,
  set_by: { 'bots.others_may_call': setBy },
});

beforeEach(() => {
  h.featureOn = true;
  h.preferences = {};
  h.policy = null;
  h.mutateAsync.mockReset().mockResolvedValue({});
});

describe('AgentPanel: let others call my bots', () => {
  it('is hidden when bots in shared workspaces are off', () => {
    h.featureOn = false;
    render(<AgentPanel />);
    expect(screen.queryByRole('switch', { name: LABEL })).toBeNull();
  });

  it('reads off when the key is absent, and says what it costs', () => {
    render(<AgentPanel />);
    const toggle = screen.getByRole('switch', { name: LABEL });
    expect(toggle).toHaveAttribute('aria-checked', 'false');
    expect(toggle).toBeEnabled();
    expect(screen.getByText('settings:othersCallBotsDesc')).toBeInTheDocument();
  });

  it('turning it on writes true', async () => {
    render(<AgentPanel />);
    fireEvent.click(screen.getByRole('switch', { name: LABEL }));
    await waitFor(() => expect(h.mutateAsync).toHaveBeenCalledWith({ other_preference: { others_may_call_my_bots: true } }));
  });

  it('turning it off deletes the key', async () => {
    h.preferences = { other_preference: { others_may_call_my_bots: true } };
    render(<AgentPanel />);
    const toggle = screen.getByRole('switch', { name: LABEL });
    expect(toggle).toHaveAttribute('aria-checked', 'true');
    fireEvent.click(toggle);
    await waitFor(() => expect(h.mutateAsync).toHaveBeenCalledWith({ other_preference: { others_may_call_my_bots: null } }));
  });

  it.each(['organization', 'deployment'] as const)('is held off with the reason while the %s does not allow it', (setBy) => {
    h.preferences = { other_preference: { others_may_call_my_bots: true } };
    h.policy = restricted(setBy);
    render(<AgentPanel />);
    const toggle = screen.getByRole('switch', { name: LABEL });
    expect(toggle).toHaveAttribute('aria-checked', 'false');
    expect(toggle).toBeDisabled();
    expect(screen.getByText(`settings:othersCallBotsDenied.${setBy}`)).toBeInTheDocument();
    fireEvent.click(toggle);
    expect(h.mutateAsync).not.toHaveBeenCalled();
  });
});
