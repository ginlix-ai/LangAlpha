import { useLayoutEffect, type ReactNode } from 'react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { act, renderHook } from '@testing-library/react';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { runAuthResets } from '@/lib/authResets';
import { queryKeys } from '@/lib/queryKeys';
import { setStorageUser } from '@/lib/userStorage';
import { useValuesHidden } from '../valuesHidden';

// Only what a sign-in or a read put in the cache: nothing here is fetched.
vi.mock('@/api/user', () => ({ getPreferences: () => new Promise(() => {}) }));

const auth = vi.hoisted(() => ({ userId: 'a' }));
vi.mock('@/config/hostMode', () => ({ isPlatformMode: true }));
vi.mock('@/config/localUser', () => ({ LOCAL_USER_ID: 'local-user', hasAuthEnv: true }));
vi.mock('@/contexts/AuthContext', () => ({ useAuth: () => auth }));

/** Where an earlier build keeps its hide, for everyone on the device. */
const KEY = 'portfolio_values_hidden';
const OWN = `user:a:${KEY}`;
const row = (valuesHidden: unknown) => ({
  other_preference: { dashboard: { widgets: [{ id: 'n', type: 'news.feed' }, { id: 'p', type: 'personal.portfolio', config: { valuesHidden } }] } },
});

function signIn(userId: string) {
  auth.userId = userId;
  setStorageUser(userId);
}

/** The hook over a preferences cache, with every value it rendered. */
function open(preferences?: unknown, alongside?: () => void) {
  const client = new QueryClient();
  const put = (data: unknown) => { client.setQueryData(queryKeys.user.preferences(), data); };
  if (preferences !== undefined) put(preferences);
  const drawn: boolean[] = [];
  const wrapper = ({ children }: { children: ReactNode }) => (
    <QueryClientProvider client={client}>{children}</QueryClientProvider>
  );
  const view = renderHook(() => {
    const value = useValuesHidden();
    drawn.push(value[0]);
    alongside?.();
    return value;
  }, { wrapper });
  return {
    // React Query tells its readers a tick later.
    arrive: (data: unknown) => act(async () => { put(data); await new Promise((r) => setTimeout(r)); }),
    drawn,
    unmount: view.unmount,
    rerender: () => view.rerender(),
    hidden: () => view.result.current[0],
    toggle: () => act(() => view.result.current[1]()),
  };
}

beforeEach(() => {
  signIn('a');
  localStorage.clear();
  // Drops what was kept in memory.
  runAuthResets();
  vi.restoreAllMocks();
});

describe('amounts hidden in a dashboard widget by an earlier build', () => {
  it('are never drawn once the preferences are in the cache', () => {
    expect(new Set(open(row(true)).drawn)).toEqual(new Set([true]));
  });

  it('are hidden as soon as the preferences arrive', async () => {
    const setting = open();
    await setting.arrive(row(true));
    expect(setting.hidden()).toBe(true);
  });

  it('stay hidden on a device whose Orders page showed amounts then', () => {
    localStorage.setItem(KEY, 'false');
    expect(open(row(true)).hidden()).toBe(true);
  });

  it('stay hidden once that widget is gone', async () => {
    const setting = open(row(true));
    await setting.arrive({ other_preference: { dashboard: { widgets: [] } } });
    expect(setting.hidden()).toBe(true);
  });

  it('are shown once someone shows them here', () => {
    const setting = open(row(true));
    setting.toggle();
    expect(setting.hidden()).toBe(false);
    setting.unmount();
    expect(open(row(true)).hidden()).toBe(false);
  });

  it('stay shown when another window shows them as this one takes the choice over', () => {
    // Its choice lands after this window rendered, before its effect.
    open(row(true), () => useLayoutEffect(() => { localStorage.setItem(OWN, 'false'); }, []));
    expect(localStorage.getItem(OWN)).toBe('false');
  });

  it.each([[null], [{}], [row(false)], [row('true')], [{ other_preference: { dashboard: { widgets: [null, {}] } } }]])(
    'says nothing for %j', (data) => {
      expect(open(data).hidden()).toBe(false);
    },
  );
});

it('follows a choice another tab stored over one this tab could not, also with no amount on screen', () => {
  const setting = open();
  const refused = vi.spyOn(Storage.prototype, 'setItem').mockImplementation(() => { throw new Error('full'); });
  setting.toggle();
  setting.toggle();
  expect(setting.hidden()).toBe(false);
  refused.mockRestore();
  setting.unmount();
  localStorage.setItem(OWN, 'true');
  window.dispatchEvent(new StorageEvent('storage', { key: OWN, newValue: 'true' }));
  expect(open().hidden()).toBe(true);
});

describe('two accounts on one browser', () => {
  it('each keep their own choice', () => {
    const a = open(row(false));
    a.toggle();
    a.toggle();
    expect(a.hidden()).toBe(false);
    a.unmount();

    signIn('b');
    const b = open(row(true));
    expect(b.drawn).not.toContain(false);
    b.unmount();

    signIn('a');
    expect(open(row(true)).hidden()).toBe(false);
  });

  it('do not share a choice the browser refused to store', () => {
    const refused = vi.spyOn(Storage.prototype, 'setItem').mockImplementation(() => { throw new Error('full'); });
    const setting = open();
    setting.toggle();
    expect(setting.hidden()).toBe(true);
    signIn('b');
    setting.rerender();
    expect(setting.hidden()).toBe(false);
    refused.mockRestore();
  });

  it("do not uncover a hide the browser refused to store with the other's choice", () => {
    const refused = vi.spyOn(Storage.prototype, 'setItem').mockImplementation(() => { throw new Error('full'); });
    const setting = open();
    setting.toggle();
    refused.mockRestore();
    localStorage.setItem(`user:b:${KEY}`, 'false');
    act(() => { window.dispatchEvent(new StorageEvent('storage', { key: `user:b:${KEY}`, newValue: 'false' })); });
    expect(setting.hidden()).toBe(true);
    act(() => { window.dispatchEvent(new StorageEvent('storage', { key: null })); });
    expect(setting.hidden()).toBe(false);
  });

  // A token renewal finds the next account before the page hears of it.
  describe('between one and the next', () => {
    it("hides amounts that may be the next one's, though this one shows its own", () => {
      localStorage.setItem(OWN, 'false');
      const setting = open(row(false));
      expect(setting.hidden()).toBe(false);
      act(() => setStorageUser('b'));
      expect(setting.hidden()).toBe(true);
      setting.toggle();
      expect(setting.hidden()).toBe(true);
      act(() => setStorageUser('a'));
      expect(setting.hidden()).toBe(false);
    });

    it("stores nothing for this one from the next one's preferences", async () => {
      const setting = open(row(false));
      act(() => setStorageUser('b'));
      await setting.arrive(row(true));
      expect({ ...localStorage }).toEqual({});
    });
  });

  it.each([['a', 'b'], ['b', 'a']])('both keep a hide an earlier build stored, %s first', (first, second) => {
    localStorage.setItem(KEY, 'true');
    for (const userId of [first, second]) {
      signIn(userId);
      const setting = open(row(false));
      expect(new Set(setting.drawn)).toEqual(new Set([true]));
      setting.unmount();
    }
    // Showing them is that account's own choice, and an earlier build still open keeps its hide.
    const shown = open(row(false));
    shown.toggle();
    expect(shown.hidden()).toBe(false);
    shown.unmount();
    expect(localStorage.getItem(KEY)).toBe('true');
    signIn(first);
    expect(open(row(false)).hidden()).toBe(true);
  });
});
