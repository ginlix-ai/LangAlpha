import { vi } from 'vitest';
import type { BrowserBounds, BrowserPage, NativeBrowserHost } from '@/lib/desktop';

/** The desktop app's native browser as the view meets it, its pushes made by hand. */
export function fakeNativeHost() {
  const pages = new Set<(page: BrowserPage) => void>();
  const touches = new Set<() => void>();
  const handBacks = new Set<() => void>();
  const newTabs = new Set<() => void>();
  const actives = new Set<() => void>();
  // The app hosts the browser and has no tab yet; null is another run hosting it.
  let now: BrowserPage | null = { url: null, tabs: [], needsChrome: false };
  const host = {
    show: vi.fn(async (_bounds: BrowserBounds) => true),
    hide: vi.fn(async () => {}),
    cover: vi.fn(async (_on: boolean): Promise<string | null> => null),
    pageNow: async () => now,
    onPage: (listener: (page: BrowserPage) => void) => { pages.add(listener); return () => { pages.delete(listener); }; },
    onTouched: (listener: () => void) => { touches.add(listener); return () => { touches.delete(listener); }; },
    onActive: (listener: () => void) => { actives.add(listener); return () => { actives.delete(listener); }; },
    onHandBack: (listener: () => void) => { handBacks.add(listener); return () => { handBacks.delete(listener); }; },
    onNewTab: (listener: () => void) => { newTabs.add(listener); return () => { newTabs.delete(listener); }; },
    openChromeSignin: vi.fn(async (): Promise<{ ok: boolean; reason?: string }> => ({ ok: true })),
    armTouch: vi.fn(),
    setHeld: vi.fn((_on: boolean) => {}),
  } satisfies NativeBrowserHost;
  return {
    host,
    pages,
    touches,
    push: (page: BrowserPage) => { for (const listener of [...pages]) listener(page); },
    touch: () => { for (const listener of [...touches]) listener(); },
    handBack: () => { for (const listener of [...handBacks]) listener(); },
    newTab: () => { for (const listener of [...newTabs]) listener(); },
    active: () => { for (const listener of [...actives]) listener(); },
    pageIs: (page: BrowserPage | null) => { now = page; },
  };
}
