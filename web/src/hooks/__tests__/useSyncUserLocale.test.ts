import { describe, it, expect, vi, beforeEach } from 'vitest';
import type { Mock } from 'vitest';
import { renderHook, waitFor } from '@testing-library/react';
import { useSyncUserLocale } from '../useSyncUserLocale';
import { applyLocale } from '../useLocaleChoice';
import { runAuthResets } from '../../lib/authResets';
import { getLocaleCookie, setLocaleCookie } from '../../lib/locale';

vi.mock('../useUser', () => ({
  useUser: vi.fn(),
}));

vi.mock('react-i18next', () => ({
  useTranslation: vi.fn(),
}));

import { useUser } from '../useUser';
import { useTranslation } from 'react-i18next';

const mockUseUser = useUser as Mock;
const mockUseTranslation = useTranslation as unknown as Mock;

type I18nStub = { language: string; changeLanguage: Mock; loadNamespaces: Mock; hasResourceBundle: Mock; options: { ns: string[]; preload?: readonly string[] } };

function makeI18n(language = 'en-US'): I18nStub {
  const stub: I18nStub = {
    language,
    changeLanguage: vi.fn((lang: string) => {
      // Mirror real i18next behavior so subsequent reads see the new language.
      stub.language = lang;
      return Promise.resolve();
    }),
    // switchLocale loads the catalogs before switching; every catalog is in.
    loadNamespaces: vi.fn(() => Promise.resolve()),
    hasResourceBundle: vi.fn(() => true),
    options: { ns: ['translation'] },
  };
  return stub;
}

function clearLocaleCookie() {
  document.cookie = 'locale=; path=/; expires=Thu, 01 Jan 1970 00:00:00 GMT';
}

let mockI18n: I18nStub;

describe('useSyncUserLocale', () => {
  beforeEach(() => {
    vi.clearAllMocks();
    clearLocaleCookie();
    // A pick or an account's language holds until the next sign-out.
    runAuthResets();
    mockI18n = makeI18n('en-US');
    mockUseTranslation.mockReturnValue({ i18n: mockI18n });
  });

  it.each([null, 'en-US'])("opens in the account's language over this browser's (%s)", async (cookie) => {
    if (cookie) setLocaleCookie(cookie);
    mockUseUser.mockReturnValue({ user: { locale: 'zh-CN' } });

    renderHook(() => useSyncUserLocale());

    await waitFor(() => expect(mockI18n.language).toBe('zh-CN'));
    expect(getLocaleCookie()).toBe('zh-CN');
  });

  it('keeps a pick made here over an account read that is older', async () => {
    mockUseUser.mockReturnValue({ user: null });
    const first = renderHook(() => useSyncUserLocale());
    await applyLocale(mockI18n, 'zh-CN');

    mockUseUser.mockReturnValue({ user: { locale: 'en-US' } });
    first.rerender();
    // Another page mounts the hook afresh, as Welcome handing over to the app does.
    first.unmount();
    renderHook(() => useSyncUserLocale());

    expect(mockI18n.language).toBe('zh-CN');
    expect(getLocaleCookie()).toBe('zh-CN');
  });

  it('follows the next account after a switch', async () => {
    mockUseUser.mockReturnValue({ user: { locale: 'zh-CN' } });
    const { rerender } = renderHook(() => useSyncUserLocale());
    await waitFor(() => expect(mockI18n.language).toBe('zh-CN'));

    runAuthResets();
    mockUseUser.mockReturnValue({ user: { locale: 'en-US' } });
    rerender();

    await waitFor(() => expect(mockI18n.language).toBe('en-US'));
  });

  it.each([null, 'fr-FR'])("leaves this browser's language when the account has %s", (locale) => {
    setLocaleCookie('zh-CN');
    mockI18n.language = 'zh-CN';
    mockUseUser.mockReturnValue({ user: { locale } });

    renderHook(() => useSyncUserLocale());

    expect(mockI18n.changeLanguage).not.toHaveBeenCalled();
    expect(getLocaleCookie()).toBe('zh-CN');
  });
});
