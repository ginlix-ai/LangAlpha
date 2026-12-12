import { afterEach, describe, expect, it, vi } from 'vitest';
import { PackClash, type PackEntry } from '../types';
import type { ShellPart } from '../slots/shell';

/**
 * A pack's public page never takes the first segment of a route `App.tsx`
 * declares, of a shell section (base's or a pack's), or of another pack's
 * public page: the router would hide one of the two.
 */

vi.mock('virtual:packs/shell', () => ({
  default: [{ pack: 'p', part: { routes: [{ section: 'markets', paths: ['/markets'], load: () => new Promise(() => {}) }] } }],
  usePackGates: () => ({}),
}));

import { claimPublicPaths } from '../publicPaths';

const load = () => new Promise<never>(() => {});
const serving = (pack: string, ...paths: string[]): PackEntry<ShellPart> => ({
  pack,
  part: { publicPages: paths.map((path) => ({ path, load })) },
});

describe('claimPublicPaths', () => {
  it('takes pages under a segment of their pack’s own, and a pack with none', () => {
    expect(() => claimPublicPaths([serving('q', '/join/one', '/join/two', '/join/:code'), { pack: 'r', part: {} }])).not.toThrow();
  });

  it.each([
    ['/s/x', 'claimed by base'],
    ['/auth/x', 'claimed by base'],
    ['/app', 'claimed by base'],
    ['/welcome', 'claimed by base'],
    ['/chat', 'a section of the app shell'],
    ['/settings/x', 'a section of the app shell'],
    ['/markets', 'a section of the app shell'],
    ['/', 'no first segment of its own'],
    ['/*', 'no first segment of its own'],
    ['/:id', 'no first segment of its own'],
    ['join', 'no first segment of its own'],
    // The router matches any case and reads `?` as optional: both would take an app route.
    ['/Chat', 'is not lower-case letters, digits and hyphens'],
    ['/SETTINGS/x', 'is not lower-case letters, digits and hyphens'],
    ['/x?/chat', 'is not lower-case letters, digits and hyphens'],
    ['/join?', 'is not lower-case letters, digits and hyphens'],
    ['/-join', 'is not lower-case letters, digits and hyphens'],
  ])('refuses %s', (path, why) => {
    expect(() => claimPublicPaths([serving('q', path)])).toThrow(PackClash);
    expect(() => claimPublicPaths([serving('q', path)])).toThrow(why);
  });

  it('refuses two packs serving one path', () => {
    expect(() => claimPublicPaths([serving('q', '/join/x'), serving('r', '/join/x')]))
      .toThrow(new PackClash('public pages: "join" is claimed by q and by r'));
  });

  it('refuses two packs under one segment, where the router would rank one over the other', () => {
    expect(() => claimPublicPaths([serving('q', '/join/:a'), serving('r', '/join/:b')]))
      .toThrow(new PackClash('public pages: "join" is claimed by q and by r'));
  });

  it('refuses one pack serving a path twice', () => {
    expect(() => claimPublicPaths([serving('q', '/join/x', '/join/x')]))
      .toThrow(new PackClash('public pages: "/join/x" is claimed by q and by q'));
  });
});

describe('the public pages module', () => {
  afterEach(() => {
    vi.doUnmock('virtual:packs/shell');
    vi.resetModules();
  });

  it('refuses a clash as it loads, before any route is drawn', async () => {
    vi.resetModules();
    vi.doMock('virtual:packs/shell', () => ({
      default: [{ pack: 'q', part: { publicPages: [{ path: '/chat', load }] } }],
      usePackGates: () => ({}),
    }));
    await expect(import('@/pages/PackPublicPages')).rejects.toThrow('public pages: q serves "/chat", whose first segment "chat" is a section of the app shell');
  });

  it('refuses a page under a pack section written in another case, which the router matches alike', async () => {
    vi.resetModules();
    vi.doMock('virtual:packs/shell', () => ({
      default: [{ pack: 'p', part: { routes: [{ section: 'Markets', paths: ['/Markets'], load }] } }],
      usePackGates: () => ({}),
    }));
    const { claimPublicPaths: claim } = await import('../publicPaths');
    expect(() => claim([serving('q', '/markets')])).toThrow('public pages: q serves "/markets", whose first segment "markets" is a section of the app shell');
  });
});
