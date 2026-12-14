import { beforeEach, expect, it, vi } from 'vitest';
import { createElement } from 'react';
import { fireEvent, screen, waitFor } from '@testing-library/react';
import { renderHookWithProviders, renderWithProviders } from '@/test/utils';
import { ApiError } from '@/api/client';
import { FinderRow } from '@/pages/Settings/panels/FinderRow';
import type { Computer } from '@/types/api';
import { changeFinder, useFinderSync } from '../finder';

const h = vi.hoisted(() => ({ finder: vi.fn(), post: vi.fn(), remove: vi.fn(), allowed: true }));
vi.mock('@/contexts/AuthContext', () => ({ useAuth: () => ({ userId: 'owner' }) }));
vi.mock('@/hooks/useFeatures', () => ({ useFeatureEnabled: () => h.allowed }));
vi.mock('react-i18next', () => ({ useTranslation: () => ({ t: (key: string) => key }) }));
vi.mock('@/lib/desktop', () => ({ desktop: { platform: 'darwin', finder: h.finder } }));
vi.mock('@/api/client', () => ({
  api: { defaults: { baseURL: 'https://api.example.org' }, post: h.post, delete: h.remove },
  ApiError: class extends Error {},
}));

const off = { state: 'off', fingerprint: 'SHA256:a/b+' } as const;
const on = { ...off, state: 'on', computer: 'device', expires: 4000000000 } as const;
const lease = { token: 'only-for-host', expires: on.expires };
const endpoint = '/api/v1/computers/device/ssh/finder?fingerprint=SHA256%3Aa%2Fb%2B';

beforeEach(() => {
  vi.resetAllMocks();
  h.allowed = true;
  h.post.mockResolvedValue({ data: lease });
});

it('does not mint a lease after a native refusal', async () => {
  h.finder.mockResolvedValue(null);
  await changeFinder('owner', 'device', 'enable', off);
  expect(h.post).not.toHaveBeenCalled();
});

it('renews the paired machine and leaves no token in the query cache', async () => {
  h.finder.mockResolvedValueOnce({ ...on, expires: 1 }).mockResolvedValueOnce(on);
  const { result, queryClient } = renderHookWithProviders(() => useFinderSync(true, 'owner'));
  await waitFor(() => expect(result.current.data).toEqual(on));
  expect(h.post).toHaveBeenCalledWith(endpoint, undefined, { signal: expect.any(AbortSignal) });
  expect(h.finder).toHaveBeenLastCalledWith({
    action: 'connect', account: 'owner', origin: 'https://api.example.org', computer: 'device',
    fingerprint: off.fingerprint, ...lease,
  });
  expect(JSON.stringify(queryClient.getQueryCache().getAll().map(q => q.state.data))).not.toContain(lease.token);
});

it.each([403, 409, 410])('retires the local domain when renewal is refused with %i', async (status) => {
  h.finder.mockResolvedValueOnce({ ...on, expires: 1 }).mockResolvedValueOnce(off);
  h.post.mockRejectedValue(Object.assign(Object.create(ApiError.prototype), { response: { status } }));
  const { result } = renderHookWithProviders(() => useFinderSync(true, 'owner'));
  await waitFor(() => expect(result.current.data).toEqual(off));
  expect(h.finder).toHaveBeenLastCalledWith(expect.objectContaining({ action: 'disconnect' }));
});

it('disconnects locally even when the server cannot be reached', async () => {
  h.finder.mockResolvedValue(off);
  h.remove.mockRejectedValue(new Error('offline'));
  await expect(changeFinder('owner', 'device', 'disable', on)).rejects.toThrow('offline');
  expect(h.finder).toHaveBeenCalledWith(expect.objectContaining({ action: 'disconnect' }));
  expect(h.remove).toHaveBeenCalledWith(endpoint);
});

it('only drops the login once authentication has settled', async () => {
  h.finder.mockResolvedValue(null);
  let ready = false;
  const { rerender } = renderHookWithProviders(() => useFinderSync(ready, null));
  expect(h.finder).not.toHaveBeenCalled();
  ready = true;
  rerender();
  await waitFor(() => expect(h.finder).toHaveBeenCalledWith(expect.objectContaining({ action: 'account', account: null })));
});

it.each([404, 503])('preserves the binding when renewal temporarily returns %i', async (status) => {
  h.finder.mockResolvedValue({ ...on, expires: 1 });
  h.post.mockRejectedValue(Object.assign(Object.create(ApiError.prototype), { response: { status } }));
  const { result } = renderHookWithProviders(() => useFinderSync(true, 'owner'));
  await waitFor(() => expect(result.current.isError).toBe(true));
  expect(h.finder).not.toHaveBeenCalledWith(expect.objectContaining({ action: 'disconnect' }));
});

it('keeps the domain when a firewall blocks a renewal before it reaches the server', async () => {
  h.finder.mockResolvedValue({ ...on, expires: 1 });
  h.post.mockRejectedValue(Object.assign(Object.create(ApiError.prototype), {
    edgeBlocked: 'firewall', response: { status: 403 },
  }));
  const { result } = renderHookWithProviders(() => useFinderSync(true, 'owner'));
  await waitFor(() => expect(result.current.isError).toBe(true));
  expect(h.finder).not.toHaveBeenCalledWith(expect.objectContaining({ action: 'disconnect' }));
});

it('shows the first renewal failure and lets the user retry without pairing again', async () => {
  const computer = { computer_id: 'device', ssh: { fingerprint: on.fingerprint } } as Computer;
  h.finder.mockImplementation(({ action }) => action === 'account' ? { ...on, expires: 1 } : on);
  h.post.mockRejectedValueOnce(Object.assign(Object.create(ApiError.prototype), { response: { status: 503 } }));
  const { rerender } = renderWithProviders(createElement(FinderRow, { computer }));

  expect(await screen.findByRole('alert')).toHaveTextContent('settings:computers.finderError');
  expect(screen.getByRole('button', { name: 'settings:computers.finderOpen' })).toBeEnabled();
  expect(screen.getByRole('button', { name: 'settings:computers.finderDisable' })).toBeEnabled();
  const other = { ...computer, ssh: { ...computer.ssh, fingerprint: 'different' } } as Computer;
  rerender(createElement(FinderRow, { computer: other }));
  expect(screen.queryByRole('alert')).toBeNull();
  rerender(createElement(FinderRow, { computer }));
  fireEvent.click(screen.getByRole('button', { name: 'common.retry' }));
  await waitFor(() => expect(screen.queryByRole('alert')).toBeNull());
  expect(h.post).toHaveBeenCalledTimes(2);
  expect(h.finder).toHaveBeenLastCalledWith(expect.objectContaining({ action: 'connect' }));
  expect(screen.getByRole('button', { name: 'settings:computers.finderOpen' })).toBeEnabled();
});

it.each([
  { allowed: true, status: 503 },
  { allowed: false, status: 503 },
  { allowed: true, status: 500 },
  { allowed: false, status: 0 },
])('reports unconfirmed revocation with policy $allowed and status $status', async ({ allowed, status }) => {
  h.allowed = allowed;
  const computer = { computer_id: 'device', ssh: { fingerprint: on.fingerprint } } as Computer;
  let connected = true;
  h.finder.mockImplementation(({ action }) => {
    if (action === 'disconnect') connected = false;
    return connected ? on : off;
  });
  h.remove.mockRejectedValue(status
    ? Object.assign(Object.create(ApiError.prototype), { response: { status } })
    : new Error('offline'));
  renderWithProviders(createElement(FinderRow, { computer }));

  fireEvent.click(await screen.findByRole('button', { name: 'settings:computers.finderDisable' }));
  expect(await screen.findByRole('alert')).toHaveTextContent('settings:computers.finderRevokePending');
  const enable = screen.queryByRole('button', { name: 'settings:computers.finderEnable' });
  if (allowed) expect(enable).toBeEnabled();
  else expect(enable).toBeNull();
  expect(h.remove).toHaveBeenCalledWith(endpoint);
  expect(h.post).not.toHaveBeenCalled();
});
