import { afterEach, describe, expect, it, vi } from 'vitest';
import { giveUpPage, leavingForNextAccount, loadForNextAccount, signInHere } from '../accountSwitch';
import { APP_ENTRY_PATH } from '../../config/hostMode';

describe('signInHere', () => {
  it('keeps the page through its own sign-in, and only through that one', async () => {
    await signInHere(async () => expect(giveUpPage()).toBe(false));
    await expect(signInHere(async () => {
      expect(giveUpPage()).toBe(false);
      throw new Error('refused');
    })).rejects.toThrow('refused');
    expect(leavingForNextAccount()).toBe(false);

    expect(giveUpPage()).toBe(true);
    expect(leavingForNextAccount()).toBe(true);
  });
});

describe('loadForNextAccount', () => {
  afterEach(() => {
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  // The menu bar panel is a window of its own: at the entry it would hold the whole app.
  it.each([
    ['/drive', APP_ENTRY_PATH],
    ['/desktop/menubar', '/desktop/menubar'],
  ])('from %s opens %s', (pathname, opens) => {
    const replace = vi.fn();
    vi.stubGlobal('location', { pathname, replace });
    const replaceState = vi.spyOn(window.history, 'replaceState').mockImplementation(() => {});
    loadForNextAccount();
    expect(replace).toHaveBeenCalledWith(opens);
    // Where a load the person stops, then tries again, opens.
    expect(replaceState).toHaveBeenCalledWith(null, '', opens);
    expect(replaceState.mock.invocationCallOrder[0]).toBeLessThan(replace.mock.invocationCallOrder[0]);
  });
});
