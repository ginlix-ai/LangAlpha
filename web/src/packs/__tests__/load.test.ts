import { afterEach, describe, expect, it, vi } from 'vitest';
import { LayoutDashboard } from 'lucide-react';
import { mergeSlot } from '../merge';
import { PackClash } from '../types';
import type { ShellPart } from '../slots/shell';
import type { PackSection, PackSetting, SettingsMetaPart, SettingsPart } from '../slots/settings';
import type { PluginsPart } from '../slots/plugins';
import type { OnboardingPart, PackWelcome } from '../slots/onboarding';
import type { IntroScenesPart } from '../slots/introScenes';
import type { WelcomeOfferPart } from '../slots/welcomeOffer';

/**
 * Every table a pack joins is merged when its module loads, so importing them
 * all with the selected packs is what proves the packs fit: a clash throws here
 * rather than in front of a user.
 */

const SLOTS = ['shell', 'settingsMeta', 'settings', 'plugins', 'onboarding', 'introScenes', 'welcomeOffer'] as const;

afterEach(() => {
  for (const slot of SLOTS) vi.doUnmock(`virtual:packs/${slot}`);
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
        import('@/pages/Settings/sections'),
        import('@/pages/Settings/Settings'),
        import('@/pages/Plugins/packParts'),
        import('@/pages/Onboarding/registry'),
        import('@/pages/Onboarding/registry/welcome'),
        import('@/pages/Onboarding/engine/introScenes'),
        import('@/pages/Onboarding/welcome/useWelcomeOffer'),
      ]),
    ).resolves.toHaveLength(11);
  });

  it('register a scene for every intro step', async () => {
    const { PAGE_INTROS } = await import('@/pages/Onboarding/registry');
    const { INTRO_VISUALS } = await import('@/pages/Onboarding/engine/introScenes');
    const unscened = PAGE_INTROS.flatMap((intro) => intro.steps.map((step) => `${intro.id}.${step.id}: ${step.visual}`))
      .filter((line) => !INTRO_VISUALS.includes(line.split(': ')[1]));
    expect(unscened).toEqual([]);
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

describe('a pack that clashes in Settings', () => {
  function packs(meta: [string, SettingsMetaPart][], panels: [string, SettingsPart][] = []) {
    vi.resetModules();
    vi.doMock('virtual:packs/settingsMeta', () => ({ default: meta.map(([pack, part]) => ({ pack, part })) }));
    vi.doMock('virtual:packs/settings', () => ({ default: panels.map(([pack, part]) => ({ pack, part })) }));
  }
  const section = (extra: Partial<PackSection> = {}): PackSection => ({
    labelKey: 'x', descKey: 'y', icon: LayoutDashboard, group: 'account', place: 'end', ...extra,
  });
  const setting = (extra: Partial<PackSetting> = {}): PackSetting => ({
    section: 'account', anchor: 'mine', labelKey: 'x', place: 'end', ...extra,
  });
  const Panel = () => null;

  it('fails the sections on one base holds', async () => {
    packs([['p', { sections: { account: section() } }]]);
    await expect(import('@/pages/Settings/sections')).rejects.toThrow('settings sections: "account" is claimed by base and by p');
  });

  it('fails the sections on one another pack holds, in any group', async () => {
    packs([['p', { sections: { mine: section() } }], ['q', { sections: { mine: section({ group: 'labs' }) } }]]);
    await expect(import('@/pages/Settings/sections')).rejects.toThrow('settings sections: "mine" is claimed by p and by q');
  });

  it('fails the sections on a group nothing holds', async () => {
    packs([['p', { sections: { mine: section({ group: 'nope' as PackSection['group'] }) } }]]);
    await expect(import('@/pages/Settings/sections')).rejects.toThrow('p puts "mine" in the group "nope", which nothing holds');
  });

  it('fails the sections on an anchor that names nothing', async () => {
    packs([['p', { sections: { mine: section({ place: { after: 'nowhere' } }) } }]]);
    await expect(import('@/pages/Settings/sections')).rejects.toThrow('settings sections in account: p places "mine" next to "nowhere"');
  });

  it('fails the portal place on two claims, or on a group that takes none', async () => {
    packs([['p', { sections: { a: section({ portalAnchor: true }) } }], ['q', { sections: { b: section({ portalAnchor: true }) } }]]);
    await expect(import('@/pages/Settings/sections')).rejects.toThrow("the portal's place in the account group is claimed by p and by q");
    packs([['p', { sections: { a: section({ group: 'app', portalAnchor: true }) } }]]);
    await expect(import('@/pages/Settings/sections')).rejects.toThrow('the app group takes none');
  });

  it('fails the searchable settings on an id or an anchor base holds', async () => {
    packs([['p', { settings: { photo: setting() } }]]);
    await expect(import('@/pages/Settings/sections')).rejects.toThrow('searchable settings: "photo" is claimed by base and by p');
    packs([['p', { settings: { mine: setting({ anchor: 'theme' }) } }]]);
    await expect(import('@/pages/Settings/sections')).rejects.toThrow('setting anchors: "theme" is claimed by base and by p');
  });

  it('fails the searchable settings on a section or an anchor that names nothing', async () => {
    packs([['p', { settings: { mine: setting({ section: 'nowhere' }) } }]]);
    await expect(import('@/pages/Settings/sections')).rejects.toThrow('p puts "mine" in the section "nowhere", which nothing holds');
    packs([['p', { settings: { mine: setting({ place: { before: 'nowhere' } }) } }]]);
    await expect(import('@/pages/Settings/sections')).rejects.toThrow('searchable settings: p places "mine" next to "nowhere"');
  });

  it('fails the page on a panel for a section the pack does not add', async () => {
    packs([['p', { sections: { mine: section() } }]], [['p', { panels: { mine: Panel } }], ['q', { panels: { mine: Panel } }]]);
    await expect(import('@/pages/Settings/Settings')).rejects.toThrow('settings panels: "mine" is claimed by p and by q');
    packs([], [['p', { panels: { account: Panel } }]]);
    await expect(import('@/pages/Settings/Settings')).rejects.toThrow('settings panels: "account" is claimed by base and by p');
    packs([['p', { sections: { mine: section() } }]], [['q', { panels: { mine: Panel } }]]);
    await expect(import('@/pages/Settings/Settings')).rejects.toThrow('settings panels: q draws "mine", which p adds');
  });

  it('fails the page on a section with no panel', async () => {
    packs([['p', { sections: { mine: section() } }]]);
    await expect(import('@/pages/Settings/Settings')).rejects.toThrow('p adds the section "mine" and draws no panel for it');
  });
});

describe('a pack that clashes on the Plugins page', () => {
  function packs(...parts: [string, PluginsPart][]) {
    vi.resetModules();
    vi.doMock('virtual:packs/plugins', () => ({ default: parts.map(([pack, part]) => ({ pack, part })) }));
  }
  const Block = () => null;

  it('fails the blocks on a place two packs draw', async () => {
    packs(['p', { blocks: { brokeragesAside: Block } }], ['q', { blocks: { brokeragesAside: Block } }]);
    await expect(import('@/pages/Plugins/packParts')).rejects.toThrow('plugin blocks: "brokeragesAside" is claimed by p and by q');
  });

  it('fails the blocks on a place the page does not have', async () => {
    packs(['p', { blocks: { nowhere: Block } as PluginsPart['blocks'] }]);
    await expect(import('@/pages/Plugins/packParts')).rejects.toThrow('p draws a block at "nowhere", which the page does not have');
  });

  it('fails the badges and switches on a key two packs use', async () => {
    packs(['p', { toolBadges: [{ key: 'b', Badge: Block }] }], ['q', { toolBadges: [{ key: 'b', Badge: Block }] }]);
    await expect(import('@/pages/Plugins/packParts')).rejects.toThrow('tool badges: "b" is claimed by p and by q');
    packs(['p', { serverSwitches: [{ key: 's', Switches: Block }] }], ['q', { serverSwitches: [{ key: 's', Switches: Block }] }]);
    await expect(import('@/pages/Plugins/packParts')).rejects.toThrow('server switches: "s" is claimed by p and by q');
  });
});

describe('a pack that clashes in onboarding', () => {
  function packs(parts: [string, OnboardingPart][], scenes: [string, IntroScenesPart][] = [], offers: [string, WelcomeOfferPart][] = []) {
    vi.resetModules();
    vi.doMock('virtual:packs/onboarding', () => ({ default: parts.map(([pack, part]) => ({ pack, part })) }));
    vi.doMock('virtual:packs/introScenes', () => ({ default: scenes.map(([pack, part]) => ({ pack, part })) }));
    vi.doMock('virtual:packs/welcomeOffer', () => ({ default: offers.map(([pack, part]) => ({ pack, part })) }));
  }
  const welcome: PackWelcome = { load: () => Promise.resolve({ default: () => null }), autoOpen: () => false, holdsBanner: () => false };
  const intro = { id: 'mine', matchRoute: () => false, steps: [{ id: 'a', visual: 'mine' }] as [{ id: string; visual: string }] };
  const task = { id: 'mine', titleKey: 'x', descKey: 'y', to: '/mine' };

  it('fails the intros on an id base holds, or an anchor that names nothing', async () => {
    packs([['p', { intros: [{ ...intro, id: 'chat', place: 'end' }] }]]);
    await expect(import('@/pages/Onboarding/registry/pageIntros')).rejects.toThrow('page intros: "chat" is claimed by base and by p');
    packs([['p', { intros: [{ ...intro, place: { after: 'nowhere' } }] }]]);
    await expect(import('@/pages/Onboarding/registry/pageIntros')).rejects.toThrow('page intros: p places "mine" next to "nowhere"');
  });

  it('fails the intros on an id another pack holds', async () => {
    packs([['p', { intros: [{ ...intro, place: 'end' }] }], ['q', { intros: [{ ...intro, place: 'end' }] }]]);
    await expect(import('@/pages/Onboarding/registry/pageIntros')).rejects.toThrow('page intros: "mine" is claimed by p and by q');
  });

  it('fails a step on an id its intro holds, an intro nothing holds, or a platform-only opening', async () => {
    packs([['p', { introSteps: [{ intro: 'thread', place: 'end', step: { id: 'memo', visual: 'mine' } }] }]]);
    await expect(import('@/pages/Onboarding/registry/pageIntros')).rejects.toThrow('steps of the thread intro: "memo" is claimed by base and by p');
    packs([['p', { introSteps: [{ intro: 'nowhere', place: 'end', step: { id: 'a', visual: 'mine' } }] }]]);
    await expect(import('@/pages/Onboarding/registry/pageIntros')).rejects.toThrow('p adds "a" to the nowhere intro, which nothing holds');
    packs([['p', { introSteps: [{ intro: 'thread', place: { after: 'nowhere' }, step: { id: 'a', visual: 'mine' } }] }]]);
    await expect(import('@/pages/Onboarding/registry/pageIntros')).rejects.toThrow('steps of the thread intro: p places "a" next to "nowhere"');
    packs([['p', { introSteps: [{ intro: 'thread', place: 'start', step: { id: 'a', visual: 'mine', platformOnly: true } }] }]]);
    await expect(import('@/pages/Onboarding/registry/pageIntros')).rejects.toThrow('the thread intro opens on "a", which only the hosted platform shows');
  });

  it('fails the tasks on an id base holds, or an anchor that names nothing', async () => {
    packs([['p', { tasks: [{ ...task, id: 'models', place: 'end' }] }]]);
    await expect(import('@/pages/Onboarding/registry/gettingStarted')).rejects.toThrow('getting-started tasks: "models" is claimed by base and by p');
    packs([['p', { tasks: [{ ...task, place: { before: 'nowhere' } }] }]]);
    await expect(import('@/pages/Onboarding/registry/gettingStarted')).rejects.toThrow('getting-started tasks: p places "mine" next to "nowhere"');
  });

  it('fails the announcements on a key two packs use', async () => {
    const a = { key: 'k', releaseVersion: '2026.01.01', modalTitleKey: 'x', modalBodyKey: 'y' };
    packs([['p', { announcements: [a] }], ['q', { announcements: [a] }]]);
    await expect(import('@/pages/Onboarding/registry/announcements')).rejects.toThrow('announcements: "k" is claimed by p and by q');
  });

  it('refuses two welcome flows, or two offers of one', async () => {
    packs([['p', { welcome }], ['q', { welcome }]]);
    await expect(import('@/pages/Onboarding/registry/welcome')).rejects.toThrow('welcome flow: "welcome" is claimed by p and by q');
    packs([], [], [['p', { useOffer: () => null }], ['q', { useOffer: () => null }]]);
    await expect(import('@/pages/Onboarding/welcome/useWelcomeOffer')).rejects.toThrow('welcome offer: "offer" is claimed by p and by q');
  });

  it('fails the scenes on a visual base or another pack holds', async () => {
    const load = () => Promise.resolve({});
    packs([], [['p', { scenes: { memo: load } }]]);
    await expect(import('@/pages/Onboarding/engine/introScenes')).rejects.toThrow('intro scenes: "memo" is claimed by base and by p');
    packs([], [['p', { scenes: { mine: load } }], ['q', { scenes: { mine: load } }]]);
    await expect(import('@/pages/Onboarding/engine/introScenes')).rejects.toThrow('intro scenes: "mine" is claimed by p and by q');
  });
});

