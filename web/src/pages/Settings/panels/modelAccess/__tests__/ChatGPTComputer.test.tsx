import type { OAuthStatus } from '@/api/oauth';
import { beforeEach, expect, it, vi } from 'vitest';
import { act, fireEvent, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { queryKeys } from '@/lib/queryKeys';
import { useRefreshAvailableModels } from '@/hooks/useProviderModels';
import { deferred, renderHookWithProviders, renderWithProviders } from '@/test/utils';

const h = vi.hoisted(() => ({
  status: { account_id: 'member', computer_id: '', relay_enabled: true, connected: true } as Partial<OAuthStatus>,
  local: false,
  signIn: vi.fn(),
  cancel: vi.fn(),
  get: vi.fn(),
  post: vi.fn(),
  remove: vi.fn(),
}));
vi.mock('@/lib/desktop', async importOriginal => ({
  ...await importOriginal<typeof import('@/lib/desktop')>(),
  desktop: { signInChatGPT: h.signIn, cancelChatGPTSignIn: h.cancel },
}));
vi.mock('@/pages/ChatAgent/hooks/useRemoteControl', () => ({
  useThisMac: () => ({
    of: () => h.local ? { trouble: null } : null,
    status: { fingerprint: 'here', helper: 'connected' },
  }),
}));
vi.mock('@/api/client', () => ({ api: { get: h.get, post: h.post, delete: h.remove } }));
vi.mock('@/hooks/useAllModels', () => ({ useAllModels: () => ({ rawModels: {}, metadata: {} }) }));
vi.mock('@/hooks/useConfiguredProviders', () => ({ useOAuthStatus: () => ({ data: h.status }) }));
vi.mock('@/pages/ChatAgent/hooks/useComputers', () => ({
  useComputers: () => ({ data: { computers: [
    { computer_id: 'vm', name: 'Linux VM', kind: 'ssh', status: 'running' },
    { computer_id: 'docker', name: 'Cloud', kind: 'docker', status: 'running' },
  ] } }),
}));

import { DeviceConnect } from '@/components/modelAccess/DeviceConnect';
import { SubscriptionSummary } from '@/components/modelAccess/SubscriptionSummary';
import { ChatGPTComputer } from '../ChatGPTComputer';

beforeEach(() => {
  vi.clearAllMocks();
  h.local = false;
  h.status = { account_id: 'member', computer_id: '', relay_enabled: true, connected: true };
});
async function pick(name: RegExp, description?: string) {
  const user = userEvent.setup();
  await user.click(screen.getByRole('button', { name: /Connection/ }));
  const option = await screen.findByRole('option', { name, description });
  expect(screen.queryByRole('option', { name: 'Cloud' })).toBeNull();
  await user.click(option);
}
const click = (name: string) => fireEvent.click(screen.getByRole('button', { name }));

it('keeps the current route until the chosen SSH computer confirms a sign-in', async () => {
  renderWithProviders(<ChatGPTComputer />);
  await pick(/Linux VM/, 'Official ChatGPT');
  expect(h.post).not.toHaveBeenCalled();
  h.post.mockResolvedValueOnce({ data: { command: 'sh login' } })
    .mockRejectedValueOnce({ response: { data: { error: { code: 'relay_login_required' } } } });
  click('Set up sign-in');
  expect(await screen.findByText('sh login')).toBeInTheDocument();
  expect(screen.getByText(/ssh -L/)).toBeInTheDocument();
  click('Use computer');
  expect(await screen.findByRole('status')).toHaveTextContent('Your previous choice is still active');
  expect(h.post).toHaveBeenLastCalledWith('/api/v1/oauth/codex/relay', { computer_id: 'vm', action: 'select', method: 'official', expected_revision: null });
  expect(h.remove).not.toHaveBeenCalled();
});

it('does not claim the old connection is active when a switch cannot be confirmed', async () => {
  renderWithProviders(<ChatGPTComputer />);
  await pick(/Linux VM/, 'Official ChatGPT');
  h.post.mockRejectedValueOnce(new Error('lost reply'));
  click('Use computer');
  expect(await screen.findByRole('status')).toHaveTextContent('Couldn’t confirm the switch');
  expect(screen.queryByText(/previous choice is still active/)).toBeNull();
});

it('lets the user leave an unavailable machine without needing a connection to it', async () => {
  Object.assign(h.status, { computer_id: 'gone', relay_enabled: false, relay_revision: 'shown' });
  renderWithProviders(<ChatGPTComputer />);
  expect(screen.getByText(/ChatGPT requests are paused/)).toBeInTheDocument();
  await pick(/server/);
  click('Use server');
  await waitFor(() => expect(h.remove).toHaveBeenCalledWith('/api/v1/oauth/codex/relay', { params: { computer_id: 'gone', account_id: 'member', expected_revision: 'shown' } }));
  expect(h.post).not.toHaveBeenCalled();
});

it('hides the control when the deployment has not enabled it', () => {
  h.status.relay_enabled = false;
  renderWithProviders(<ChatGPTComputer>Server sign-in</ChatGPTComputer>);
  expect(screen.queryByRole('button', { name: /Connection/ })).toBeNull();
  expect(screen.getByText('Server sign-in')).toBeInTheDocument();
});

it('sets up device sign-in for Codex and keeps the official login on that computer independent', async () => {
  h.status.computer_id = 'vm';
  Object.assign(h.status, { relay_revision: 'initial' });
  renderWithProviders(<ChatGPTComputer />);
  expect(screen.getByRole('link', { name: /Manage usage/ })).toBeInTheDocument();
  await pick(/Linux VM/, 'Codex OAuth');
  h.post.mockResolvedValueOnce({ data: { command: 'sh codex/login' } });
  click('Set up sign-in');
  expect(await screen.findByText('sh codex/login')).toBeInTheDocument();
  expect(screen.queryByText(/ssh -L/)).toBeNull();
  expect(h.post).toHaveBeenCalledWith('/api/v1/oauth/codex/relay', { computer_id: 'vm', action: 'prepare', method: 'codex' });
  h.post.mockResolvedValueOnce({ data: {} });
  click('Use computer');
  await waitFor(() => expect(h.post).toHaveBeenLastCalledWith('/api/v1/oauth/codex/relay', {
    computer_id: 'vm', action: 'select', method: 'codex',
    expected_revision: 'initial',
  }));
});

it('offers local setup before a server account exists and advances only after selection', async () => {
  h.status.connected = false;
  const connected = vi.fn();
  renderWithProviders(<ChatGPTComputer onConnected={connected}>Server sign-in</ChatGPTComputer>);
  expect(screen.getByText('Server sign-in')).toBeInTheDocument();
  expect(screen.queryByText('Current')).toBeNull();
  await pick(/Linux VM/, 'Codex OAuth');
  expect(screen.queryByText('Server sign-in')).toBeNull();
  expect(connected).not.toHaveBeenCalled();
  h.post.mockResolvedValueOnce({ data: {} });
  click('Use computer');
  await waitFor(() => expect(connected).toHaveBeenCalledOnce());
});

it('discards a late model list from the previous ChatGPT account', async () => {
  const onConnected = vi.fn();
  const { queryClient } = renderWithProviders(<ChatGPTComputer onConnected={onConnected} />);
  const queryKey = queryKeys.providerModels.available('codex-oauth');
  const oldList = deferred<string[]>();
  const refresh = renderHookWithProviders(useRefreshAvailableModels, { queryClient });
  const oldRefresh = deferred<{ data: string[] }>();
  h.get.mockReturnValueOnce(oldRefresh.promise);
  const manual = refresh.result.current('codex-oauth').catch(() => null);
  expect(h.get).toHaveBeenCalledOnce();
  const pending = queryClient.fetchQuery({ queryKey, queryFn: () => oldList.promise }).catch(() => null);
  await pick(/Linux VM/, 'Codex OAuth');
  h.post.mockResolvedValueOnce({ data: {} });
  click('Use computer');
  await waitFor(() => expect(onConnected).toHaveBeenCalledOnce());
  oldList.resolve(['old']);
  oldRefresh.resolve({ data: ['old'] });
  expect(await pending).toBeNull();
  expect(await manual).toBeNull();
  expect(queryClient.getQueryData(queryKey)).toBeUndefined();
});

it('allows sign-out after permission is withdrawn without offering a new connection', async () => {
  Object.assign(h.status, { computer_id: 'vm', relay_revision: 'confirmed' });
  const close = vi.fn();
  renderWithProviders(<ChatGPTComputer removalOnly onConnected={close} />);
  expect(screen.queryByRole('button', { name: /Connection/ })).toBeNull();
  expect(screen.queryByText('Set up sign-in')).toBeNull();
  click('Sign out on computer');
  expect(h.post).not.toHaveBeenCalled();
  h.post.mockResolvedValueOnce({ data: { revoked: true } });
  click('Confirm sign out');
  await waitFor(() => expect(close).toHaveBeenCalledOnce());
  expect(h.post).toHaveBeenCalledWith('/api/v1/oauth/codex/relay', { computer_id: 'vm', action: 'remove', method: 'official', expected_account: 'member', expected_revision: 'confirmed' });
});

it('opens the paired desktop and selects only the identity that completed sign-in', async () => {
  h.local = true;
  Object.assign(h.status, { relay_revision: 'before-approval' });
  const connected = vi.fn();
  renderWithProviders(<ChatGPTComputer onConnected={connected} />);
  await pick(/Linux VM/, 'Official ChatGPT');
  h.post.mockResolvedValueOnce({ data: { machine_id: 'local', command: 'sh login' } }).mockResolvedValueOnce({ data: {} });
  const approval = deferred<string>();
  h.signIn.mockReturnValueOnce(approval.promise);
  click('Sign in with ChatGPT');
  await waitFor(() => expect(h.signIn).toHaveBeenCalledWith(
    { machine: 'local', fingerprint: 'here', method: 'official' }, expect.any(Function)));
  expect(screen.queryByText('sh login')).toBeNull();
  expect(h.post).toHaveBeenCalledTimes(1);
  approval.resolve('approved');
  await waitFor(() => expect(connected).toHaveBeenCalledOnce());
  expect(h.post).toHaveBeenLastCalledWith('/api/v1/oauth/codex/relay',
    { computer_id: 'vm', action: 'select', method: 'official', expected_account: 'approved', expected_revision: 'before-approval' });
});

it('cancels the local device approval and ignores a late answer', async () => {
  h.local = true;
  renderWithProviders(<ChatGPTComputer />);
  await pick(/Linux VM/, 'Codex OAuth');
  h.post.mockResolvedValueOnce({ data: { machine_id: 'local' } });
  const approval = deferred<string>();
  h.signIn.mockImplementationOnce((_, show) => { show('TEST-ONLY'); return approval.promise; });
  click('Sign in with ChatGPT');
  await screen.findByText('TEST-ONLY');
  click('Cancel');
  expect(h.cancel).toHaveBeenCalledOnce();
  await act(async () => {
    approval.resolve('late');
    await approval.promise;
  });
  expect(screen.queryByText('TEST-ONLY')).toBeNull();
  expect(h.post).toHaveBeenCalledTimes(1);
});

it('keeps manual setup reachable on a desktop paired to an older server', async () => {
  h.local = true;
  renderWithProviders(<ChatGPTComputer />);
  await pick(/Linux VM/, 'Official ChatGPT');
  h.post.mockResolvedValueOnce({ data: { command: 'sh login' } });
  click('Sign in with ChatGPT');
  await screen.findByText('sh login');
  expect(h.signIn).not.toHaveBeenCalled();
});

it.each([
  ['Codex OAuth', /another Codex account/],
  ['Official ChatGPT', /Sign in with the original account/],
] as const)('keeps the current route and explains account mismatches for %s', async (method, message) => {
  h.local = true;
  renderWithProviders(<ChatGPTComputer />);
  await pick(/Linux VM/, method);
  h.post.mockResolvedValueOnce({ data: { machine_id: 'local' } });
  h.signIn.mockResolvedValueOnce({ error: 'account_changed' });
  click('Sign in with ChatGPT');
  expect(await screen.findByText(message)).toHaveAttribute('role', 'status');
  expect(h.post).toHaveBeenCalledTimes(1);
});

it('directs the user back to setup if the runner is missing', async () => {
  renderWithProviders(<ChatGPTComputer />);
  await pick(/Linux VM/, 'Official ChatGPT');
  h.post.mockRejectedValueOnce({ response: { data: { error: { code: 'relay_setup_failed' } } } });
  click('Use computer');
  expect(await screen.findByText(/set up ChatGPT there again/)).toHaveAttribute('role', 'status');
});

it('allows a retry immediately after cancelling a slow preparation', async () => {
  h.local = true;
  renderWithProviders(<ChatGPTComputer />);
  await pick(/Linux VM/, 'Official ChatGPT');
  const first = deferred<{ data: { machine_id: string } }>();
  h.post.mockReturnValueOnce(first.promise).mockResolvedValueOnce({ data: { command: 'sh retry' } });
  click('Sign in with ChatGPT');
  await waitFor(() => expect(h.post).toHaveBeenCalledOnce());
  click('Cancel');
  click('Sign in with ChatGPT');
  expect(await screen.findByText('sh retry')).toBeInTheDocument();
  await act(async () => {
    first.resolve({ data: { machine_id: 'old' } });
    await first.promise;
  });
  expect(h.signIn).not.toHaveBeenCalled();
});

it.each([true, false])('shows a disabled relay as unavailable (compact %s)', compact => {
  Object.assign(h.status, { computer_id: 'vm', state: 'disconnected', relay_enabled: false });
  renderWithProviders(<SubscriptionSummary provider="codex-oauth" compact={compact} />);
  expect(screen.getByText('Unavailable')).toBeInTheDocument();
  expect(h.get).not.toHaveBeenCalled();
});

it('finishes server sign-in when status arrives before the remaining refreshes', async () => {
  const user = userEvent.setup();
  const connected = vi.fn();
  const view = () => (
    <ChatGPTComputer>
      <DeviceConnect provider="codex-oauth" onConnected={connected} onCancel={vi.fn()} />
    </ChatGPTComputer>
  );
  h.status.connected = false;
  const { queryClient, rerender } = renderWithProviders(view());
  const pending = deferred<void>();
  const refresh = vi.spyOn(queryClient, 'invalidateQueries').mockReturnValueOnce(pending.promise);
  h.post.mockResolvedValueOnce({ data: { user_code: 'TEST', interval: 0.001 } })
    .mockResolvedValueOnce({ data: { status: 'success', account_id: 'new' } });
  await user.click(screen.getByRole('checkbox'));
  await user.click(screen.getByRole('button', { name: 'Get my code' }));
  await waitFor(() => expect(refresh).toHaveBeenCalled());
  h.status = { ...h.status, connected: true, account_id: 'new' };
  rerender(view());
  await act(async () => pending.resolve());
  expect(connected).toHaveBeenCalledOnce();
});

it('cancels a pending desktop approval when the server account changes', async () => {
  h.local = true;
  const { rerender } = renderWithProviders(<ChatGPTComputer />);
  await pick(/Linux VM/, 'Codex OAuth');
  h.post.mockResolvedValueOnce({ data: { machine_id: 'local' } });
  const approval = deferred<string>();
  h.signIn.mockReturnValueOnce(approval.promise);
  click('Sign in with ChatGPT');
  await waitFor(() => expect(h.signIn).toHaveBeenCalledOnce());
  h.status = { ...h.status, account_id: 'new' };
  rerender(<ChatGPTComputer />);
  expect(h.cancel).toHaveBeenCalledOnce();
  await act(async () => approval.resolve('late'));
  expect(h.post).toHaveBeenCalledOnce();
  expect(screen.getByRole('button', { name: 'Sign in with ChatGPT' })).toBeEnabled();
});

it('asks again if the active connection changed and came back before confirmation', () => {
  Object.assign(h.status, { computer_id: 'vm', relay_revision: 'first' });
  const { rerender } = renderWithProviders(<ChatGPTComputer removalOnly />);
  click('Sign out on computer');
  expect(screen.getByRole('button', { name: 'Confirm sign out' })).toBeInTheDocument();
  h.status = { ...h.status, relay_revision: 'second' };
  rerender(<ChatGPTComputer removalOnly />);
  expect(screen.getByRole('button', { name: 'Sign out on computer' })).toBeInTheDocument();
  expect(h.post).not.toHaveBeenCalled();
});

it('keeps the error but requires fresh confirmation after losing the sign-out reply', async () => {
  h.status = { ...h.status, computer_id: 'vm', relay_revision: 'first' };
  const { rerender } = renderWithProviders(<ChatGPTComputer removalOnly />);
  click('Sign out on computer');
  h.post.mockRejectedValueOnce(new Error('reply lost'));
  click('Confirm sign out');
  await screen.findByText(/Could not reach the computer/);
  h.status = { ...h.status, relay_revision: 'second' };
  rerender(<ChatGPTComputer removalOnly />);
  expect(screen.getByText(/Could not reach the computer/)).toBeInTheDocument();
  click('Sign out on computer');
  h.post.mockResolvedValueOnce({ data: { revoked: true } });
  click('Confirm sign out');
  await waitFor(() => expect(h.post).toHaveBeenLastCalledWith('/api/v1/oauth/codex/relay',
    expect.objectContaining({ expected_revision: 'second' })));
});
