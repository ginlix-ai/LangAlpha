/**
 * The notice a user whose Claude sign-in was removed sees until they dismiss
 * it, which leads to setting up Claude Code, or to the model settings where
 * that is done already or not offered.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { fireEvent, screen } from '@testing-library/react';
import { renderWithProviders } from '@/test/utils';
import { CLAUDE_CODE_CHOICE_URL, CLAUDE_CODE_DOCS, MODEL_ACCESS_URL } from '@/lib/claudeCode';
import type { ClaudeCodeSetup } from '@/api/model';

const state = vi.hoisted(() => ({
  prefs: null as unknown,
  loaded: true,
  setup: { setup: null as unknown, isLoading: false, unread: false },
  mutate: vi.fn(),
  setupArgs: vi.fn(),
  subscriptionsAllowed: true,
}));

vi.mock('@/hooks/usePreferences', () => ({
  usePreferences: () => ({ preferences: state.prefs, isLoading: !state.loaded, isLoaded: state.loaded }),
}));
vi.mock('@/hooks/useAccount', () => ({
  useRule: () => ({ allowed: state.subscriptionsAllowed, who: { start: '', mid: '' } }),
}));
vi.mock('@/hooks/useUpdatePreferences', () => ({
  useUpdatePreferences: () => ({ mutate: state.mutate }),
}));
vi.mock('@/hooks/useClaudeCode', () => ({
  useClaudeCodeSetup: (args: unknown) => {
    state.setupArgs(args);
    return state.setup;
  },
}));
vi.mock('@/config/hostMode', async (original) => ({
  ...(await original<typeof import('@/config/hostMode')>()),
  HOST_MODE: 'oss',
  isPlatformMode: false,
}));

import ClaudeSignInRetired from '../ClaudeSignInRetired';

const setupOf = (over: Partial<ClaudeCodeSetup> = {}): ClaudeCodeSetup => ({
  state: 'not_connected', on: true, computers: [], saved_token_runs: false, cloud: true, too_small: [], ...over,
});
const flagged = (value: unknown) => ({ other_preference: { claude_sign_in_retired: value } });
const banner = () => screen.queryByRole('region', { name: 'The Claude sign-in has ended' });

describe('ClaudeSignInRetired', () => {
  beforeEach(() => {
    state.prefs = flagged(true);
    state.loaded = true;
    state.subscriptionsAllowed = true;
    state.setup = { setup: setupOf(), isLoading: false, unread: false };
    state.mutate.mockClear();
    state.setupArgs.mockClear();
  });

  it('leads to setting up Claude Code and its docs', () => {
    renderWithProviders(<ClaudeSignInRetired />);
    expect(banner()).toHaveTextContent('the default model runs now. To keep using your Claude plan, set up Claude Code.');
    expect(screen.getByRole('link', { name: 'Set up Claude Code' })).toHaveAttribute('href', CLAUDE_CODE_CHOICE_URL);
    expect(screen.getByRole('link', { name: /Learn more/ })).toHaveAttribute('href', CLAUDE_CODE_DOCS!.setUp);
  });

  it.each([
    ['a token for it is added', { setup: setupOf({ state: 'connected' }), isLoading: false, unread: false }],
    ['the server does not offer it', { setup: null, isLoading: false, unread: false }],
  ])('leads to the model settings instead where %s', (_, setup) => {
    state.setup = setup;
    renderWithProviders(<ClaudeSignInRetired />);
    expect(screen.getByRole('link', { name: 'Choose a model' })).toHaveAttribute('href', MODEL_ACCESS_URL);
    expect(banner()).not.toHaveTextContent('Claude Code');
  });

  it.each([
    ['not set up', { setup: setupOf(), isLoading: false, unread: false }],
    ['unread', { setup: null, isLoading: false, unread: true }],
  ])('never offers Claude Code, %s, to a user a rule keeps off their own subscriptions', (_, setup) => {
    state.subscriptionsAllowed = false;
    state.setup = setup;
    renderWithProviders(<ClaudeSignInRetired />);
    expect(screen.getByRole('link', { name: 'Choose a model' })).toHaveAttribute('href', MODEL_ACCESS_URL);
    expect(banner()).not.toHaveTextContent('Claude Code');
  });

  it('waits for where Claude Code stands, so its action does not change under the reader', () => {
    state.setup = { setup: null, isLoading: true, unread: false };
    renderWithProviders(<ClaudeSignInRetired />);
    expect(banner()).toBeNull();
  });

  it.each([
    ['who never had the sign-in', {}, true],
    ['who dismissed it', flagged(null), true],
    ['whose preferences are not read yet', null, false],
  ])('is not shown to a user %s, and asks nothing for them', (_, prefs, loaded) => {
    state.prefs = prefs;
    state.loaded = loaded;
    renderWithProviders(<ClaudeSignInRetired />);
    expect(banner()).toBeNull();
    expect(state.setupArgs).toHaveBeenLastCalledWith({ enabled: false });
  });

  it('is dismissed for good', () => {
    renderWithProviders(<ClaudeSignInRetired />);
    fireEvent.click(screen.getByRole('button', { name: 'Dismiss' }));
    expect(state.mutate).toHaveBeenCalledWith({ other_preference: { claude_sign_in_retired: null } });
  });
});
