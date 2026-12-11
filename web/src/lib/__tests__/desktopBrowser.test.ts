/**
 * The native browser's bridge calls are made from effects on every Browser tab,
 * in a browser too, so the host is offered only by a shell that can draw it,
 * and each call is quiet on a shell that lacks it or whose channel throws.
 */
import { afterEach, describe, expect, it, vi } from 'vitest';

async function load(bridge: Record<string, unknown> | undefined) {
  vi.resetModules();
  if (bridge) window.langalphaDesktop = bridge as never;
  else delete window.langalphaDesktop;
  return import('../desktop');
}

afterEach(() => {
  delete window.langalphaDesktop;
});

const BOUNDS = { x: 1, y: 2, width: 3, height: 4 };

describe('nativeBrowserHost', () => {
  it('is offered by no browser, and by no shell without showBrowser or setBrowserHeld', async () => {
    expect((await load(undefined)).nativeBrowserHost()).toBeNull();
    expect((await load({ version: '0.4.0', platform: 'darwin' })).nativeBrowserHost()).toBeNull();
    // A shell that cannot keep the person's input off a page they do not hold gets the stream.
    expect((await load({ version: '0.5.0', platform: 'darwin', showBrowser: async () => true })).nativeBrowserHost()).toBeNull();
  });

  it('answers quietly on a shell whose channels throw or that lacks the rest', async () => {
    const desktop = await load({
      version: '0.5.0',
      platform: 'darwin',
      showBrowser: () => { throw new Error('gone'); },
      hideBrowser: () => Promise.reject(new Error('gone')),
      coverBrowser: () => { throw new Error('gone'); },
      onBrowserPage: () => { throw new Error('gone'); },
      onBrowserTouched: () => { throw new Error('gone'); },
      setBrowserHeld: () => { throw new Error('gone'); },
    });
    const host = desktop.nativeBrowserHost()!;
    await expect(host.show(BOUNDS)).resolves.toBe(false);
    await expect(host.hide()).resolves.toBeUndefined();
    await expect(host.cover(true)).resolves.toBeNull();
    await expect(host.pageNow()).resolves.toBeNull();
    expect(host.onPage(() => {})).toBeTypeOf('function');
    expect(host.onTouched(() => {})).toBeTypeOf('function');
    expect(host.onKey(() => {})).toBeTypeOf('function');
    expect(host.openChromeSignin).toBeNull();
    expect(() => host.armTouch()).not.toThrow();
    expect(() => host.setHeld(true)).not.toThrow();
  });

  it("hears the Browser tab's keys on one channel, and only the hand-back on an older shell", async () => {
    const shell = { version: '0.5.0', platform: 'darwin', showBrowser: async () => true, setBrowserHeld: () => {} };
    let key: ((action: string) => void) | null = null;
    const host = (await load({ ...shell, onBrowserKey: (cb: typeof key) => { key = cb; return () => {}; } })).nativeBrowserHost()!;
    const heard = vi.fn();
    host.onKey(heard);
    key!('new-tab');
    key!('hand-back');
    expect(heard.mock.calls).toEqual([['new-tab'], ['hand-back']]);

    let handBack: (() => void) | null = null;
    const older = (await load({ ...shell, onBrowserHandBack: (cb: typeof handBack) => { handBack = cb; return () => {}; } })).nativeBrowserHost()!;
    const heardOlder = vi.fn();
    older.onKey(heardOlder);
    handBack!();
    expect(heardOlder.mock.calls).toEqual([['hand-back']]);
  });

  it('forwards each call and its answer, and takes only an image for a still', async () => {
    const off = vi.fn();
    const bridge = {
      version: '0.5.0',
      platform: 'darwin',
      showBrowser: vi.fn(async () => true),
      hideBrowser: vi.fn(async () => {}),
      coverBrowser: vi.fn(async (on: boolean) => (on ? 'data:image/jpeg;base64,AA' : 'javascript:x')),
      onBrowserPage: vi.fn(() => off),
      onBrowserTouched: vi.fn(() => off),
      openChromeSignin: vi.fn(async () => ({ ok: true })),
      setBrowserHeld: vi.fn(() => { throw new Error('gone'); }),
    };
    const host = (await load(bridge)).nativeBrowserHost()!;
    await expect(host.show(BOUNDS)).resolves.toBe(true);
    expect(bridge.showBrowser).toHaveBeenCalledWith(BOUNDS);
    await expect(host.cover(true)).resolves.toBe('data:image/jpeg;base64,AA');
    await expect(host.cover(false)).resolves.toBeNull();
    const listener = () => {};
    host.onPage(listener)();
    expect(bridge.onBrowserPage).toHaveBeenCalledWith(listener);
    expect(off).toHaveBeenCalledTimes(1);
    await expect(host.openChromeSignin?.()).resolves.toEqual({ ok: true });
    expect(() => host.setHeld(true)).not.toThrow();
    expect(bridge.setBrowserHeld).toHaveBeenCalledWith(true);
  });

  it('arms the next touch by placing the view again where it is, and not once hidden', async () => {
    const bridge = {
      version: '0.5.0',
      platform: 'darwin',
      showBrowser: vi.fn(async () => true),
      hideBrowser: vi.fn(async () => {}),
      setBrowserHeld: vi.fn(),
    };
    const host = (await load(bridge)).nativeBrowserHost()!;
    host.armTouch();
    expect(bridge.showBrowser).not.toHaveBeenCalled();
    await host.show(BOUNDS);
    host.armTouch();
    expect(bridge.showBrowser.mock.calls).toEqual([[BOUNDS], [BOUNDS]]);
    await host.hide();
    host.armTouch();
    expect(bridge.showBrowser).toHaveBeenCalledTimes(2);
  });
});
