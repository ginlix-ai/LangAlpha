import { expect, it, vi } from 'vitest';
import { act, waitFor } from '@testing-library/react';
import { renderHookWithProviders } from '@/test/utils';
import { queryKeys } from '@/lib/queryKeys';

const oauth = vi.hoisted(() => ({ getOAuthStatus: vi.fn(), getSubscriptionUsage: vi.fn(), changeChatGPTComputer: vi.fn() }));
vi.mock('@/api/oauth', async (original) => ({ ...(await original<typeof import('@/api/oauth')>()), ...oauth }));

import { useOAuthStatus } from '../useConfiguredProviders';
import { useChatGPTConnection } from '../useModelAccessActions';
import { useSubscriptionUsage } from '../useSubscriptionUsage';

const signedIn = (account_id: string) => ({ connected: true, state: 'connected', account_id });
const reading = { account_id: 'a', five_hour: null, seven_day: { used: 0.99, resets_at: '2099-01-01T00:00:00Z' }, limits: [], observed_at: '2026-12-31T00:00:00Z' };

/** The status read again, as a connect does here or a return to this tab after one in another. */
const open = async () => {
  oauth.getOAuthStatus.mockReset().mockResolvedValue(signedIn('a'));
  oauth.getSubscriptionUsage.mockReset().mockResolvedValueOnce(reading).mockRejectedValue(new Error('502'));
  const hook = renderHookWithProviders(() => useSubscriptionUsage('codex-oauth'));
  await waitFor(() => expect(hook.result.current.data).toEqual(reading));
  const reread = () => act(() => hook.queryClient.invalidateQueries({ queryKey: queryKeys.oauth.status('codex') }));
  return { ...hook, reread };
};

it("never shows another account's use, even where the new one's cannot be read", async () => {
  const { result, reread } = await open();
  oauth.getOAuthStatus.mockResolvedValue(signedIn('b'));
  await reread();
  await waitFor(() => expect(result.current.isError).toBe(true));
  expect(result.current.data).toBeUndefined();
});

it('refuses the reading of an account the status does not name yet', async () => {
  const { result, reread, queryClient } = await open();
  oauth.getSubscriptionUsage.mockReset().mockResolvedValue({ ...reading, account_id: 'b' });
  await reread();
  await waitFor(() => expect(queryClient.getQueryState(queryKeys.oauth.usage('codex', 'a'))?.status).toBe('error'));
  expect(result.current.data).toEqual(reading);
  oauth.getOAuthStatus.mockResolvedValue(signedIn('b'));
  await reread();
  await waitFor(() => expect(result.current.data).toEqual({ ...reading, account_id: 'b' }));
});

it('keeps the last reading of the same account where a read fails', async () => {
  const { result, reread, queryClient } = await open();
  await reread();
  await waitFor(() => expect(queryClient.getQueryState(queryKeys.oauth.usage('codex', 'a'))?.status).toBe('error'));
  expect(result.current.data).toEqual(reading);
});

it('asks nothing with no sign-in', async () => {
  oauth.getOAuthStatus.mockReset().mockResolvedValue({ connected: false, state: 'disconnected', account_id: null });
  oauth.getSubscriptionUsage.mockReset();
  const { result } = renderHookWithProviders(() => ({ status: useOAuthStatus('codex-oauth'), usage: useSubscriptionUsage('codex-oauth') }));
  await waitFor(() => expect(result.current.status.data?.state).toBe('disconnected'));
  expect(result.current.usage.fetchStatus).toBe('idle');
  expect(oauth.getSubscriptionUsage).not.toHaveBeenCalled();
});

it('reads local Codex usage and clears it when the same machine uses official sign-in', async () => {
  const local = { ...signedIn('a'), computer_id: 'vm', relay_method: 'codex' };
  oauth.getOAuthStatus.mockReset().mockResolvedValue(local);
  oauth.getSubscriptionUsage.mockReset().mockResolvedValue(reading);
  const { result, queryClient } = renderHookWithProviders(() => useSubscriptionUsage('codex-oauth'));
  await waitFor(() => expect(result.current.data).toEqual(reading));
  oauth.getOAuthStatus.mockResolvedValue({ ...local, relay_method: 'official' });
  const change = renderHookWithProviders(useChatGPTConnection, { queryClient });
  await act(async () => {
    await change.result.current.mutateAsync({ action: 'select', computerId: 'vm', method: 'official' });
  });
  await waitFor(() => expect(result.current.data).toBeNull());
  expect(oauth.getSubscriptionUsage).toHaveBeenCalledTimes(1);
});

it.each([
  ['logout', false],
  ['logout', true],
  ['remove', true],
] as const)('refreshes the revision after %s (lost reply %s)', async (action, lost) => {
  const status = signedIn('a');
  oauth.getOAuthStatus.mockResolvedValue({ ...status, relay_revision: 'first' });
  const { result, queryClient } = renderHookWithProviders(() => useOAuthStatus('codex-oauth'));
  await waitFor(() => expect(result.current.data?.relay_revision).toBe('first'));
  const change = renderHookWithProviders(useChatGPTConnection, { queryClient });
  oauth.getOAuthStatus.mockResolvedValue({ ...status, relay_revision: 'second' });
  await act(async () => {
    if (lost) oauth.changeChatGPTComputer.mockRejectedValueOnce(new Error('lost reply'));
    const request = change.result.current.mutateAsync({ action, computerId: 'vm', method: 'official' });
    if (lost) await expect(request).rejects.toThrow('lost reply');
    else await request;
  });
  await waitFor(() => expect(result.current.data?.relay_revision).toBe('second'));
});

it.each(['select', 'server'] as const)('reads the committed route after a lost %s reply without repeating the write', async action => {
  const local = { ...signedIn('local'), computer_id: 'vm', relay_method: 'official' };
  const server = signedIn('server');
  const [before, after] = action === 'select' ? [server, local] : [local, server];
  oauth.getOAuthStatus.mockReset().mockResolvedValue(before);
  oauth.changeChatGPTComputer.mockReset().mockRejectedValueOnce(new Error('lost reply'));
  const { result } = renderHookWithProviders(() => ({
    status: useOAuthStatus('codex-oauth'), change: useChatGPTConnection(),
  }));
  await waitFor(() => expect(result.current.status.data).toEqual(before));
  oauth.getOAuthStatus.mockResolvedValue(after);
  await act(async () => {
    const request = result.current.change.mutateAsync(action === 'select'
      ? { action, computerId: 'vm', method: 'official', expectedRevision: null }
      : { action, computerId: 'vm', accountId: 'local', expectedRevision: 'first' });
    await expect(request).rejects.toThrow('lost reply');
  });
  await waitFor(() => expect(result.current.status.data).toEqual(after));
  expect(oauth.changeChatGPTComputer).toHaveBeenCalledOnce();
});
