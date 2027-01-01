import { beforeEach, expect, it, vi } from 'vitest';
import { fireEvent, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { queryKeys } from '@/lib/queryKeys';
import { useRefreshAvailableModels } from '@/hooks/useProviderModels';
import { deferred, renderHookWithProviders, renderWithProviders } from '@/test/utils';

const h = vi.hoisted(() => ({
  status: { computer_id: '', relay_enabled: true, connected: true },
  get: vi.fn(),
  post: vi.fn(),
  remove: vi.fn(),
}));
vi.mock('@/api/client', () => ({ api: { get: h.get, post: h.post, delete: h.remove } }));
vi.mock('@/hooks/useConfiguredProviders', () => ({ useOAuthStatus: () => ({ data: h.status }) }));
vi.mock('@/pages/ChatAgent/hooks/useComputers', () => ({
  useComputers: () => ({ data: { computers: [
    { computer_id: 'vm', name: 'Linux VM', kind: 'ssh', status: 'running' },
    { computer_id: 'docker', name: 'Cloud', kind: 'docker', status: 'running' },
  ] } }),
}));

import { ChatGPTComputer } from '../ChatGPTComputer';

beforeEach(() => {
  vi.clearAllMocks();
  h.status = { computer_id: '', relay_enabled: true, connected: true };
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
  h.post.mockResolvedValueOnce({ data: { command: 'sh login' } }).mockRejectedValueOnce(new Error());
  click('Set up sign-in');
  expect(await screen.findByText('sh login')).toBeInTheDocument();
  expect(screen.getByText(/ssh -L/)).toBeInTheDocument();
  click('Use computer');
  expect(await screen.findByRole('status')).toHaveTextContent('Your previous choice is still active');
  expect(h.post).toHaveBeenLastCalledWith('/api/v1/oauth/codex/relay', { computer_id: 'vm', action: 'select', method: 'official' });
  expect(h.remove).not.toHaveBeenCalled();
});

it('lets the user leave an unavailable machine without needing a connection to it', async () => {
  h.status = { computer_id: 'gone', relay_enabled: false, connected: true };
  renderWithProviders(<ChatGPTComputer />);
  expect(screen.getByText(/ChatGPT requests are paused/)).toBeInTheDocument();
  await pick(/server/);
  click('Use server');
  await waitFor(() => expect(h.remove).toHaveBeenCalledWith('/api/v1/oauth/codex/relay'));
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
  await waitFor(() => expect(h.post).toHaveBeenLastCalledWith('/api/v1/oauth/codex/relay', { computer_id: 'vm', action: 'select', method: 'codex' }));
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
  h.status.computer_id = 'vm';
  const close = vi.fn();
  renderWithProviders(<ChatGPTComputer removalOnly onConnected={close} />);
  expect(screen.queryByRole('button', { name: /Connection/ })).toBeNull();
  expect(screen.queryByText('Set up sign-in')).toBeNull();
  click('Sign out on computer');
  expect(h.post).not.toHaveBeenCalled();
  h.post.mockResolvedValueOnce({ data: { revoked: true } });
  click('Confirm sign out');
  await waitFor(() => expect(close).toHaveBeenCalledOnce());
  expect(h.post).toHaveBeenCalledWith('/api/v1/oauth/codex/relay', { computer_id: 'vm', action: 'remove', method: 'official' });
});
