import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { act, render } from '@testing-library/react';
import { MemoryRouter } from 'react-router';
import { onlineManager, QueryClient, QueryClientProvider } from '@tanstack/react-query';

// The whole path a stamp takes, down to the request: the loop this guards
// against came from the write's own rollback and refetch.
const { getPreferences, updatePreferences } = vi.hoisted(() => ({ getPreferences: vi.fn(), updatePreferences: vi.fn() }));
vi.mock('@/api/user', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/user')>()),
  getPreferences,
  updatePreferences,
}));
const account = vi.hoisted(() => ({ id: 'u1' as string | null }));
vi.mock('@/hooks/useUser', () => ({ useUser: () => ({ user: account.id ? { user_id: account.id, onboarding_completed: true } : null }) }));
vi.mock('@/hooks/useOnboardingRoute', () => ({ useOnboardingRoute: () => ({ kind: 'done' }) }));
vi.mock('@/hooks/useOnboardingProgress', () => ({ useOnboardingProgress: () => ({ progress: null }) }));
vi.mock('@/hooks/useWorkspaces', () => ({ useWorkspaces: () => ({ data: undefined }) }));
vi.mock('@/pages/ChatAgent/hooks/useThreadKind', () => ({ useThreadKind: () => ({ kind: null, reading: false }) }));

import { OnboardingProvider } from '../OnboardingProvider';

let row: { other_preference: Record<string, unknown> };
const refuse = () => Promise.reject(new Error('Request failed with status code 503'));
const accept = (patch: typeof row) => {
  row = { other_preference: { ...row.other_preference, ...patch.other_preference } };
  return Promise.resolve(row);
};
/** In steps, since a render waits for the end of the `act` it was asked for in. */
async function wait(ms: number) {
  for (let left = ms; left > 0; left -= 250) await act(() => vi.advanceTimersByTimeAsync(Math.min(left, 250)));
}

async function openTab() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const tab = () => (
    <QueryClientProvider client={client}>
      <MemoryRouter initialEntries={['/elsewhere']}>
        <OnboardingProvider>{null}</OnboardingProvider>
      </MemoryRouter>
    </QueryClientProvider>
  );
  const view = render(tab());
  await wait(100);
  /** Signs out and in as another account, which leaves the provider mounted. */
  const switchTo = async (id: string) => {
    for (const next of [null, id]) {
      account.id = next;
      row = { other_preference: {} };
      await act(async () => {
        client.clear();
        view.rerender(tab());
        await client.refetchQueries();
      });
    }
    await wait(500);
  };
  return { ...view, switchTo };
}

describe('OnboardingProvider: a first-run stamp the server refuses', () => {
  beforeEach(() => {
    vi.useFakeTimers();
    localStorage.clear();
    account.id = 'u1';
    row = { other_preference: {} };
    getPreferences.mockReset().mockImplementation(() => Promise.resolve(row));
    updatePreferences.mockReset().mockImplementation(refuse);
  });
  afterEach(() => {
    act(() => onlineManager.setOnline(true));
    vi.useRealTimers();
  });

  it('is sent again after waits that grow to half a minute, not on its own rollback', async () => {
    await openTab();
    expect(updatePreferences).toHaveBeenCalledTimes(1);
    await wait(60_000);
    // Waits of 1, 2, 4, 8 and 16 s, then 30, each cut by up to 30%.
    expect(updatePreferences.mock.calls.length).toBeGreaterThanOrEqual(6);
    expect(updatePreferences.mock.calls.length).toBeLessThanOrEqual(8);
    const before = updatePreferences.mock.calls.length;
    await wait(300_000);
    expect(updatePreferences.mock.calls.length - before).toBeLessThanOrEqual(15);
  });

  it('lands within half a minute of writes working again, once', async () => {
    await openTab();
    await wait(60_000);
    updatePreferences.mockClear().mockImplementation(accept);
    await wait(30_000);
    expect(updatePreferences).toHaveBeenCalledTimes(1);
    expect(row.other_preference.onboarding).toMatchObject({ firstRunAt: expect.any(Number) });
    await wait(300_000);
    expect(updatePreferences).toHaveBeenCalledTimes(1);
  });

  it('is sent at once when the browser comes back online', async () => {
    await openTab();
    await wait(60_000);
    updatePreferences.mockClear().mockImplementation(accept);
    act(() => void window.dispatchEvent(new Event('online')));
    await wait(100);
    expect(updatePreferences).toHaveBeenCalledTimes(1);
  });

  it('sends nothing while offline, then lands once', async () => {
    await openTab();
    act(() => onlineManager.setOnline(false));
    updatePreferences.mockClear().mockImplementation(accept);
    await wait(300_000);
    expect(updatePreferences).not.toHaveBeenCalled();
    act(() => onlineManager.setOnline(true));
    await wait(100);
    expect(updatePreferences).toHaveBeenCalledTimes(1);
    await wait(60_000);
    expect(updatePreferences).toHaveBeenCalledTimes(1);
  });

  it('stamps the next account in the same tab at once, whether the last one landed or was refused', async () => {
    for (const last of [accept, refuse]) {
      account.id = 'u1';
      row = { other_preference: {} };
      updatePreferences.mockImplementation(last);
      const { switchTo, unmount } = await openTab();
      await wait(40_000);
      updatePreferences.mockClear().mockImplementation(accept);
      await switchTo('u2');
      expect(updatePreferences).toHaveBeenCalledTimes(1);
      expect(row.other_preference.onboarding).toMatchObject({ firstRunAt: expect.any(Number) });
      unmount();
    }
  });

  it("stamps the next account once the last one's stamp, still out at the switch, fails", async () => {
    let fail = () => {};
    updatePreferences.mockImplementation(() => new Promise((_, reject) => { fail = () => reject(new Error('Network Error')); }));
    const { switchTo } = await openTab();
    await switchTo('u2');
    updatePreferences.mockClear().mockImplementation(accept);
    fail();
    await wait(500);
    expect(updatePreferences).toHaveBeenCalledTimes(1);
    expect(row.other_preference.onboarding).toMatchObject({ firstRunAt: expect.any(Number) });
  });

  it('stops with the page', async () => {
    const { unmount } = await openTab();
    updatePreferences.mockClear();
    unmount();
    act(() => void window.dispatchEvent(new Event('online')));
    await wait(60_000);
    expect(updatePreferences).not.toHaveBeenCalled();
  });
});
