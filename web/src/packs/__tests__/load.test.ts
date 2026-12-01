import { afterEach, describe, expect, it, vi } from 'vitest';
import { LayoutDashboard } from 'lucide-react';
import { mergeSlot } from '../merge';
import { PackClash } from '../types';
import type { ShellPart } from '../slots/shell';

/**
 * Every table a pack joins is merged when its module loads, so importing them
 * all with the selected packs is what proves the packs fit: a clash throws here
 * rather than in front of a user.
 */

afterEach(() => {
  vi.doUnmock('virtual:packs/shell');
  vi.resetModules();
});

describe('the selected packs', () => {
  it('load into every registry without a clash', async () => {
    await expect(
      Promise.all([
        import('@/lib/appRoutes'),
        import('@/components/nav/navItems'),
        import('@/components/Main/Main'),
        import('@/lib/desktopMenuCommands/MenuCommandHandler'),
      ]),
    ).resolves.toHaveLength(4);
  });
});

describe('mergeSlot', () => {
  const key = (entry: string) => entry;

  it('puts each entry where it says, next to base or an earlier pack', () => {
    expect(
      mergeSlot('t', ['b', 'd'], [
        { pack: 'p', place: 'start', entry: 'a' },
        { pack: 'p', place: { after: 'b' }, entry: 'c' },
        { pack: 'q', place: { before: 'c' }, entry: 'bb' },
        { pack: 'q', place: 'end', entry: 'e' },
      ], key),
    ).toEqual(['a', 'b', 'bb', 'c', 'd', 'e']);
  });

  it('refuses a key base holds, naming both owners', () => {
    expect(() => mergeSlot('nav items', ['/chat'], [{ pack: 'p', place: 'end', entry: '/chat' }], key))
      .toThrow(new PackClash('nav items: "/chat" is claimed by base and by p'));
  });

  it('refuses a key another pack holds', () => {
    expect(() =>
      mergeSlot('t', [], [
        { pack: 'p', place: 'end', entry: 'x' },
        { pack: 'q', place: 'end', entry: 'x' },
      ], key),
    ).toThrow('t: "x" is claimed by p and by q');
  });

  it('refuses an anchor that names nothing', () => {
    expect(() => mergeSlot('t', ['a'], [{ pack: 'p', place: { after: 'zz' }, entry: 'b' }], key))
      .toThrow('t: p places "b" next to "zz", which nothing holds');
  });
});

describe('a pack that clashes', () => {
  function packs(...parts: [string, ShellPart][]) {
    vi.resetModules();
    vi.doMock('virtual:packs/shell', () => ({
      default: parts.map(([pack, part]) => ({ pack, part })),
      usePackGates: () => ({}),
    }));
  }
  const page = () => Promise.resolve({ default: () => null });

  it('fails the nav on a key base holds', async () => {
    packs(['p', { nav: [{ key: '/chat', icon: LayoutDashboard, labelKey: 'x', match: 'prefix', place: 'end' }] }]);
    await expect(import('@/components/nav/navItems')).rejects.toThrow('nav items: "/chat" is claimed by base and by p');
  });

  it('fails the routes on a section base holds', async () => {
    packs(['p', { routes: [{ section: 'chat', paths: ['/chat/x'], load: page }] }]);
    await expect(import('@/lib/appRoutes')).rejects.toThrow('route sections: "chat" is claimed by base and by p');
  });

  it('fails the routes on a path outside the section', async () => {
    packs(['p', { routes: [{ section: 'mine', paths: ['/chat/x'], load: page }] }]);
    await expect(import('@/lib/appRoutes')).rejects.toThrow('p routes "/chat/x" outside its section "mine"');
  });

  it('fails the routes on two openings', async () => {
    packs(['p', { opening: '/chat' }], ['q', { opening: '/chat' }]);
    await expect(import('@/lib/appRoutes')).rejects.toThrow('opening page: claimed by p and q');
  });

  it('fails the warm order on an anchor that names nothing', async () => {
    packs(['p', { routes: [{ section: 'mine', paths: ['/mine'], load: page, warm: { after: 'nowhere' } }] }]);
    await expect(import('@/components/Main/Main')).rejects.toThrow('warm order: p places "mine" next to "nowhere"');
  });

  it('fails the menu commands on one base carries out', async () => {
    packs(['p', { menuCommands: { 'new-thread': { route: '/mine' } } }]);
    await expect(import('@/lib/desktopMenuCommands/MenuCommandHandler')).rejects.toThrow(
      'menu commands: "new-thread" is claimed by base and by p',
    );
  });
});
