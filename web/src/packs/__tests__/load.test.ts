import { afterEach, describe, expect, it, vi } from 'vitest';
import { LayoutDashboard } from 'lucide-react';
import type { ChatPart, ChatPanelsPart, ChatToolsPart } from '../slots/chat';
import type { FilePanelPart, PackLauncher, PackTabKind } from '../slots/filePanel';
import { mergeLookup, mergeNamespaced, mergeSlot } from '../merge';
import { PackClash } from '../types';
import type { ShellPart } from '../slots/shell';
import type { PackSection, PackSetting, SettingsMetaPart, SettingsPart } from '../slots/settings';
import type { PluginsPart } from '../slots/plugins';
import type { BrokeragesPart } from '../slots/brokerages';
import type { OnboardingPart, PackWelcome } from '../slots/onboarding';
import type { IntroScenesPart } from '../slots/introScenes';
import type { WelcomeOfferPart } from '../slots/welcomeOffer';
import { blockKind, type MessageBlockKind } from '../slots/chat';
import type { ChatStreamPart } from '../slots/chatStream';
import type { ChatStatusPart } from '../slots/chatStatus';
import type { ChatViewPart } from '../slots/chatView';
import type { WakeupRowKind } from '../slots/chat';
import type { WakeupsPart } from '../slots/wakeups';
import type { AnchorFacets, CommentAnchorsPart, CommentTargetKind } from '../slots/commentAnchors';
import type { PaletteKindEntry, PalettePart } from '../slots/palette';
import type { PaletteKindsPart } from '../slots/paletteKinds';
import type { MenubarPart } from '../slots/menubar';
import type { DesktopSettingsPart } from '../slots/desktopSettings';
import type { AutomationTriggersPart, TriggerKindEntry } from '../slots/automationTriggers';
import type { AutomationFormsPart, TriggerForm } from '../slots/automationForms';
import type { AutomationsPart, TriggerView } from '../slots/automations';
import type { AutomationCardsPart } from '../slots/automationCards';
import type { BridgePart, MethodEntry } from '../slots/bridge';
import type { BridgeProtocolPart, PackBridgeScope } from '../slots/bridgeProtocol';
import type { RefusalsPart } from '../slots/refusals';

/**
 * Every table a pack joins is merged when its module loads, so importing them
 * all with the selected packs is what proves the packs fit: a clash throws here
 * rather than in front of a user.
 */

const SLOTS = [
  'shell', 'settingsMeta', 'settings', 'plugins', 'brokerages', 'onboarding', 'introScenes', 'welcomeOffer', 'chat', 'chatPanels', 'chatTools', 'chatProgress',
  'filePanel', 'chatView', 'chatStream', 'commentAnchors', 'commandReports', 'chatStatus', 'wakeups', 'paletteKinds', 'palette',
  'menubar', 'desktopSettings', 'automationTriggers', 'automationForms', 'automations', 'automationCards', 'introMarks',
  'bridgeProtocol', 'bridge', 'refusals',
] as const;

afterEach(() => {
  for (const slot of SLOTS) vi.doUnmock(`virtual:packs/${slot}`);
  vi.resetModules();
});

describe('the selected packs', () => {
  // Its first import transforms and evaluates most of the app, which takes
  // seconds on a loaded machine: the bound below only stops a hang.
  it('load into every registry without a clash', async () => {
    await expect(
      Promise.all([
        import('@/lib/appRoutes'),
        import('@/pages/PackPublicPages'),
        import('@/components/nav/navItems'),
        import('@/components/Main/Main'),
        import('@/lib/desktopMenuCommands/MenuCommandHandler'),
        import('@/pages/Settings/sections'),
        import('@/pages/Settings/Settings'),
        import('@/pages/Plugins/packParts'),
        import('@/lib/brokerageRegistry'),
        import('@/pages/Onboarding/registry'),
        import('@/pages/Onboarding/registry/welcome'),
        import('@/pages/Onboarding/engine/introScenes'),
        import('@/pages/Onboarding/welcome/useWelcomeOffer'),
        import('@/pages/ChatAgent/components/charts/InlineArtifactCards'),
        import('@/pages/ChatAgent/components/charts/panelArtifacts'),
        import('@/pages/ChatAgent/components/toolDisplayConfig'),
        import('@/lib/packTabs'),
        import('@/pages/ChatAgent/components/filePanel/tabKinds'),
        import('@/pages/ChatAgent/components/filePanel/tabViews'),
        import('@/pages/ChatAgent/components/chatView/packProviders'),
        import('@/pages/ChatAgent/components/messageList/blockKinds'),
        import('@/pages/ChatAgent/session/stream/sideChannelArtifact'),
        import('@/pages/ChatAgent/components/artifactComments/anchorKinds'),
        import('@/pages/ChatAgent/components/artifactComments/commentTargets'),
        import('@/pages/ChatAgent/components/StatusPanel'),
        import('@/pages/ChatAgent/components/chatView/trayFaces'),
        import('@/pages/ChatAgent/components/messageList/wakeupKinds'),
        import('@/pages/ChatAgent/components/messageList/packUserDecks'),
        import('@/pages/ChatAgent/session/stream/processStreamEvent'),
        import('@/pages/ChatAgent/hooks/workspaceRowActions'),
        import('@/pages/ChatAgent/components/ToolApprovalCard'),
        import('@/pages/ChatAgent/session/interrupts/toolApprovalCard'),
        import('@/pages/ChatAgent/components/charts/InlinePreviewCard'),
        import('@/pages/ChatAgent/components/filePanel/packActions'),
        import('@/hooks/useUpdatePreferences'),
        import('@/pages/ChatAgent/utils/wakeupKinds'),
        import('@/components/CommandPalette/prefixes'),
        import('@/components/CommandPalette/packKinds'),
        import('@/pages/DesktopMenubar/menubarParts'),
        import('@/lib/desktopSettings'),
        import('@/pages/Settings/panels/desktopRows'),
        import('@/pages/Automations/utils/triggerKinds'),
        import('@/pages/Automations/utils/triggerForms'),
        import('@/pages/Automations/utils/templates'),
        import('@/pages/Automations/utils/quickPicks'),
        import('@/pages/Automations/triggerViews'),
        import('@/pages/ChatAgent/components/charts/automationCardKinds'),
        import('@/pages/Onboarding/engine/introScenes/charts'),
        import('@/lib/appBridge/protocol'),
        import('@/lib/appBridge/methods'),
        import('@/pages/ChatAgent/components/thumbDownCategories'),
        import('@/lib/threadLifecycle/feedClient'),
        import('@/api/refusals/words'),
        import('@/components/jobProgress/progressKinds'),
      ]),
    ).resolves.toHaveLength(54);
  }, 30_000);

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

describe('mergeLookup', () => {
  it("joins base's entries and each pack's", () => {
    expect(mergeLookup('t', { a: 1 }, [{ pack: 'p', entries: { b: 2 } }, { pack: 'q', entries: undefined }])).toEqual({ a: 1, b: 2 });
  });

  it('refuses a key base or another pack holds, naming both owners', () => {
    expect(() => mergeLookup('t', { a: 1 }, [{ pack: 'p', entries: { a: 2 } }])).toThrow('t: "a" is claimed by base and by p');
    expect(() => mergeLookup('t', {}, [{ pack: 'p', entries: { b: 1 } }, { pack: 'q', entries: { b: 2 } }]))
      .toThrow('t: "b" is claimed by p and by q');
  });
});

describe('mergeNamespaced', () => {
  it("joins each pack's own keys", () => {
    expect(mergeNamespaced('t', [{ pack: 'p', entries: { 'p.a': 1 } }, { pack: 'q', entries: { 'q.a': 2 } }, { pack: 'r', entries: undefined }]))
      .toEqual({ 'p.a': 1, 'q.a': 2 });
  });

  it("refuses a key outside the pack's own names: base's, another pack's, or its bare prefix", () => {
    for (const key of ['run_started', 'q.a', 'pa.b', 'p.']) {
      expect(() => mergeNamespaced('t', [{ pack: 'p', entries: { [key]: 1 } }]))
        .toThrow(`t: p declares "${key}", which is not one of its own "p.<name>" keys`);
    }
  });

  it('refuses a name its rule does not take', () => {
    expect(mergeNamespaced('t', [{ pack: 'p', entries: { 'p.ok_1': 1 } }], /^[a-z][a-z0-9_]*$/)).toEqual({ 'p.ok_1': 1 });
    expect(() => mergeNamespaced('t', [{ pack: 'p', entries: { 'p.fetchPages': 1 } }], /^[a-z][a-z0-9_]*$/))
      .toThrow('t: p declares "p.fetchPages", whose name does not match /^[a-z][a-z0-9_]*$/');
  });

  it('drops such a key in a production build and reports it, keeping the rest', async () => {
    vi.resetModules();
    const reportCaughtError = vi.fn();
    vi.doMock('@/lib/sentry', () => ({ reportCaughtError }));
    vi.stubEnv('DEV', false);
    const logged = vi.spyOn(console, 'error').mockImplementation(() => {});
    try {
      const { mergeNamespaced: merge } = await import('../merge');
      expect(merge('t', [{ pack: 'p', entries: { 'p.a': 1, 'q.a': 2 } }, { pack: 'q', entries: { 'q.b': 3 } }]))
        .toEqual({ 'p.a': 1, 'q.b': 3 });
      const clash = new PackClash('t: p declares "q.a", which is not one of its own "p.<name>" keys');
      expect(logged).toHaveBeenCalledWith(clash);
      expect(reportCaughtError).toHaveBeenCalledTimes(1);
      expect(reportCaughtError).toHaveBeenCalledWith(clash, { pack: 'p', pack_table: 't' });
    } finally {
      vi.unstubAllEnvs();
      vi.doUnmock('@/lib/sentry');
      logged.mockRestore();
    }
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

  it('fails the routes on a section App.tsx routes ahead of the shell', async () => {
    packs(['p', { routes: [{ section: 'setup', paths: ['/setup'], load: page }] }]);
    await expect(import('@/lib/appRoutes')).rejects.toThrow('route sections: "setup" is claimed by base and by p');
    packs(['p', { routes: [{ section: 'welcome', paths: ['/welcome'], load: page }] }]);
    await expect(import('@/lib/appRoutes')).rejects.toThrow('route sections: "welcome" is claimed by base and by p');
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

  it("fails the feed on an event outside the pack's own names", async () => {
    packs(['p', { feedEvents: { thread_title: () => {} } }]);
    await expect(import('@/lib/threadLifecycle/feedClient')).rejects.toThrow(
      'feedEvents: p declares "thread_title", which is not one of its own "p.<name>" keys',
    );
  });

  it('loads the feed in a production build past such an event, which a throw would blank the app for', async () => {
    packs(['p', { feedEvents: { thread_title: () => {} } }]);
    vi.stubEnv('DEV', false);
    const logged = vi.spyOn(console, 'error').mockImplementation(() => {});
    try {
      await expect(import('@/lib/threadLifecycle/feedClient')).resolves.toBeDefined();
      expect(String(logged.mock.calls[0]?.[0])).toContain('feedEvents: p declares "thread_title"');
    } finally {
      vi.unstubAllEnvs();
      logged.mockRestore();
    }
  });
});

describe('a pack that words a refusal', () => {
  it("fails the words on a code outside the pack's own names", async () => {
    vi.resetModules();
    const part: RefusalsPart = { words: { 'q.list_full': 'x' } };
    vi.doMock('virtual:packs/refusals', () => ({ default: [{ pack: 'p', part }] }));
    await expect(import('@/api/refusals/words')).rejects.toThrow(
      'refusals: p declares "q.list_full", which is not one of its own "p.<name>" keys',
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

  it('fails the brokerage tabs on an id another holds, base’s own included', async () => {
    const tab = (id: string) => ({ brokerageTabs: [{ id, labelKey: id, Body: Block }] });
    packs(['p', tab('mine')], ['q', tab('mine')]);
    await expect(import('@/pages/Plugins/packParts')).rejects.toThrow('brokerage tabs: "mine" is claimed by p and by q');
    packs(['p', tab('connections')]);
    await expect(import('@/pages/Plugins/packParts')).rejects.toThrow('brokerage tabs: "connections" is claimed by base and by p');
  });

  it('fails the brokerage registry where two packs keep one', async () => {
    vi.resetModules();
    const registry: BrokeragesPart = { list: async () => [], setEnabled: async () => ({}) as never, iconPath: (name) => name };
    vi.doMock('virtual:packs/brokerages', () => ({ default: [{ pack: 'p', part: registry }, { pack: 'q', part: registry }] }));
    await expect(import('@/lib/brokerageRegistry')).rejects.toThrow('brokerage registry: "registry" is claimed by p and by q');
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
    packs([['p', { introSteps: [{ intro: 'thread', place: 'end', step: { id: 'memory', visual: 'mine' } }] }]]);
    await expect(import('@/pages/Onboarding/registry/pageIntros')).rejects.toThrow('steps of the thread intro: "memory" is claimed by base and by p');
    packs([['p', { introSteps: [{ intro: 'nowhere', place: 'end', step: { id: 'a', visual: 'mine' } }] }]]);
    await expect(import('@/pages/Onboarding/registry/pageIntros')).rejects.toThrow('p adds "a" to the nowhere intro, which nothing holds');
    packs([['p', { introSteps: [{ intro: 'thread', place: { after: 'nowhere' }, step: { id: 'a', visual: 'mine' } }] }]]);
    await expect(import('@/pages/Onboarding/registry/pageIntros')).rejects.toThrow('steps of the thread intro: p places "a" next to "nowhere"');
    packs([['p', { introSteps: [{ intro: 'thread', place: 'start', step: { id: 'a', visual: 'mine', platformOnly: true } }] }]]);
    await expect(import('@/pages/Onboarding/registry/pageIntros')).rejects.toThrow('the thread intro can open on "a", which only the hosted platform shows');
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
    packs([], [['p', { scenes: { memory: load } }]]);
    await expect(import('@/pages/Onboarding/engine/introScenes')).rejects.toThrow('intro scenes: "memory" is claimed by base and by p');
    packs([], [['p', { scenes: { mine: load } }], ['q', { scenes: { mine: load } }]]);
    await expect(import('@/pages/Onboarding/engine/introScenes')).rejects.toThrow('intro scenes: "mine" is claimed by p and by q');
  });
});

describe('a pack that clashes in the chat', () => {
  function packs(cards: [string, ChatPart][], panels: [string, ChatPanelsPart][] = [], tools: [string, ChatToolsPart][] = []) {
    vi.resetModules();
    vi.doMock('virtual:packs/chat', () => ({ default: cards.map(([pack, part]) => ({ pack, part })) }));
    vi.doMock('virtual:packs/chatPanels', () => ({ default: panels.map(([pack, part]) => ({ pack, part })) }));
    vi.doMock('virtual:packs/chatTools', () => ({ default: tools.map(([pack, part]) => ({ pack, part })) }));
  }
  const Card = () => null;
  const tool = { displayName: 'Mine', i18nKey: 'mine', icon: LayoutDashboard };

  it('fails the cards on a type base or another pack holds', async () => {
    packs([['p', { cards: { web_search: { Inline: Card } } }]]);
    await expect(import('@/pages/ChatAgent/components/charts/InlineArtifactCards')).rejects.toThrow('inline cards: "web_search" is claimed by base and by p');
    packs([['p', { cards: { mine: { Inline: Card } } }], ['q', { cards: { mine: { Inline: Card } } }]]);
    await expect(import('@/pages/ChatAgent/components/charts/InlineArtifactCards')).rejects.toThrow('inline cards: "mine" is claimed by p and by q');
  });

  it('fails the cards on a tool another card draws', async () => {
    packs([['p', { cards: { mine: { Inline: Card, tools: ['WebSearch'] } } }]]);
    await expect(import('@/pages/ChatAgent/components/charts/InlineArtifactCards')).rejects.toThrow('card tools: "WebSearch" is claimed by base and by p');
    packs([['p', { cards: { a: { Inline: Card, tools: ['get_x'] } } }], ['q', { cards: { b: { Inline: Card, tools: ['get_x'] } } }]]);
    await expect(import('@/pages/ChatAgent/components/charts/InlineArtifactCards')).rejects.toThrow('card tools: "get_x" is claimed by p and by q');
  });

  it('fails the panels on a type base or another pack holds', async () => {
    packs([], [['p', { panels: { automations: { Panel: Card } } }]]);
    await expect(import('@/pages/ChatAgent/components/charts/panelArtifacts')).rejects.toThrow('detail panels: "automations" is claimed by base and by p');
    packs([], [['p', { panels: { mine: { Panel: Card } } }], ['q', { panels: { mine: { Panel: Card } } }]]);
    await expect(import('@/pages/ChatAgent/components/charts/panelArtifacts')).rejects.toThrow('detail panels: "mine" is claimed by p and by q');
  });

  it('fails the thumbs-down categories on a key base or another pack holds, or an anchor that names nothing', async () => {
    const at = { after: 'incorrectData' } as const;
    packs([['p', { issueCategories: [{ value: 'Too slow', key: 'tooSlow', place: 'end' }] }]]);
    await expect(import('@/pages/ChatAgent/components/thumbDownCategories')).rejects.toThrow('thumbs-down categories: "tooSlow" is claimed by base and by p');
    packs([['p', { issueCategories: [{ value: 'A', key: 'mine', place: at }] }], ['q', { issueCategories: [{ value: 'B', key: 'mine', place: at }] }]]);
    await expect(import('@/pages/ChatAgent/components/thumbDownCategories')).rejects.toThrow('thumbs-down categories: "mine" is claimed by p and by q');
    packs([['p', { issueCategories: [{ value: 'A', key: 'mine', place: { after: 'nothing' } }] }]]);
    await expect(import('@/pages/ChatAgent/components/thumbDownCategories')).rejects.toThrow('thumbs-down categories: p places "mine" next to "nothing", which nothing holds');
  });

  it('fails the tool names on one base or another pack holds', async () => {
    packs([], [], [['p', { tools: { Bash: tool } }]]);
    await expect(import('@/pages/ChatAgent/components/toolDisplayConfig')).rejects.toThrow('tool display: "Bash" is claimed by base and by p');
    packs([], [], [['p', { tools: { get_x: tool } }], ['q', { tools: { get_x: tool } }]]);
    await expect(import('@/pages/ChatAgent/components/toolDisplayConfig')).rejects.toThrow('tool display: "get_x" is claimed by p and by q');
  });
});

describe('a pack that clashes in the file panel', () => {
  function packs(parts: [string, FilePanelPart][], views: [string, ChatPart][] = []) {
    vi.resetModules();
    vi.doMock('virtual:packs/filePanel', () => ({ default: parts.map(([pack, part]) => ({ pack, part })) }));
    vi.doMock('virtual:packs/chat', () => ({ default: views.map(([pack, part]) => ({ pack, part })) }));
  }
  const kind: PackTabKind = {
    parse: () => null,
    store: () => ({}),
    id: () => 'x',
    viewOf: () => 'x',
    open: () => ({}),
    label: () => ({ name: 'x', detail: null }),
    icon: LayoutDashboard,
  };
  const Body = () => null;
  const launcher = (key: string, opens = 'mine'): PackLauncher => ({
    key, place: 'end', kind: opens, labelKey: 'x', icon: LayoutDashboard, ask: () => ({}),
  });
  const tabs = (name = 'mine') => ({ tabs: { [name]: kind }, bodies: { [name]: Body } });

  it('fails the kinds on one base or another pack holds, naming both owners', async () => {
    packs([['p', tabs('file')]]);
    await expect(import('@/pages/ChatAgent/components/filePanel/tabKinds')).rejects.toThrow('file panel tab kinds: "file" is claimed by base and by p');
    packs([['p', tabs('pack')]]);
    await expect(import('@/pages/ChatAgent/components/filePanel/tabKinds')).rejects.toThrow('file panel tab kinds: "pack" is claimed by base and by p');
    packs([['p', tabs()], ['q', tabs()]]);
    await expect(import('@/pages/ChatAgent/components/filePanel/tabKinds')).rejects.toThrow('file panel tab kinds: "mine" is claimed by p and by q');
  });

  it('fails the kinds on one with no body, or a body for no kind of its own', async () => {
    packs([['p', { tabs: { mine: kind }, bodies: {} }]]);
    await expect(import('@/pages/ChatAgent/components/filePanel/tabKinds')).rejects.toThrow('file panel tab kinds: p adds "mine" and draws no body for it');
    packs([['p', { tabs: {}, bodies: { mine: Body } }]]);
    await expect(import('@/pages/ChatAgent/components/filePanel/tabKinds')).rejects.toThrow('file panel tab bodies: p draws "mine", which no kind of its own names');
    packs([['p', tabs()], ['q', { tabs: {}, bodies: { mine: Body } }]]);
    await expect(import('@/pages/ChatAgent/components/filePanel/tabKinds')).rejects.toThrow('file panel tab bodies: q draws "mine", which no kind of its own names');
  });

  it('fails the sources where two packs serve one kind under one name', async () => {
    const source = { kind: 'chart' as const, name: 'paper', load: async () => { throw new Error('unused'); } };
    packs([['p', { ...tabs(), sources: [source] }], ['q', { ...tabs('theirs'), sources: [source] }]]);
    await expect(import('@/pages/ChatAgent/components/filePanel/tabKinds')).rejects.toThrow('file panel sources for "chart": "paper" is claimed by p and by q');
  });

  it('fails the launchers on a key base or another pack holds, naming both owners', async () => {
    packs([['p', { ...tabs(), launchers: [launcher('browser')] }]]);
    await expect(import('@/pages/ChatAgent/components/filePanel/tabKinds')).rejects.toThrow('file panel launchers: "browser" is claimed by base and by p');
    packs([['p', { ...tabs(), launchers: [launcher('files')] }]]);
    await expect(import('@/pages/ChatAgent/components/filePanel/tabKinds')).rejects.toThrow('file panel launchers: "files" is claimed by base and by p');
    packs([['p', { ...tabs(), launchers: [launcher('mine')] }], ['q', { ...tabs('theirs'), launchers: [launcher('mine', 'theirs')] }]]);
    await expect(import('@/pages/ChatAgent/components/filePanel/tabKinds')).rejects.toThrow('file panel launchers: "mine" is claimed by p and by q');
  });

  it("fails a launcher that opens a kind not its pack's own", async () => {
    packs([['p', { ...tabs(), launchers: [launcher('go', 'file')] }]]);
    await expect(import('@/pages/ChatAgent/components/filePanel/tabKinds')).rejects.toThrow('file panel launchers: p\'s "go" opens "file", which no kind of its own names');
    packs([['p', tabs()], ['q', { ...tabs('theirs'), launchers: [launcher('go', 'mine')] }]]);
    await expect(import('@/pages/ChatAgent/components/filePanel/tabKinds')).rejects.toThrow('file panel launchers: q\'s "go" opens "mine", which no kind of its own names');
  });

  it('fails the tab views on a kind base or another pack holds', async () => {
    packs([], [['p', { tabs: { file: { width: 'surface' } } }]]);
    await expect(import('@/pages/ChatAgent/components/filePanel/tabViews')).rejects.toThrow('file panel tab views: "file" is claimed by base and by p');
    packs([], [['p', { tabs: { mine: { width: 'surface' } } }], ['q', { tabs: { mine: { width: 'document' } } }]]);
    await expect(import('@/pages/ChatAgent/components/filePanel/tabViews')).rejects.toThrow('file panel tab views: "mine" is claimed by p and by q');
  });
});

describe('a pack that clashes in messages or comments', () => {
  function packs(
    chat: [string, ChatPart][],
    stream: [string, ChatStreamPart][] = [],
    anchors: [string, CommentAnchorsPart][] = [],
  ) {
    vi.resetModules();
    vi.doMock('virtual:packs/chat', () => ({ default: chat.map(([pack, part]) => ({ pack, part })) }));
    vi.doMock('virtual:packs/chatStream', () => ({ default: stream.map(([pack, part]) => ({ pack, part })) }));
    vi.doMock('virtual:packs/commentAnchors', () => ({ default: anchors.map(([pack, part]) => ({ pack, part })) }));
  }
  const block: MessageBlockKind = blockKind({ plan: () => null, key: () => 'k', same: () => true, Block: () => null });
  const blocks = (name: string): ChatPart => ({ blocks: { [name]: block } });
  const facets: AnchorFacets = {
    place: () => undefined,
    partEntries: () => null,
    partKey: () => '',
    partLabels: () => null,
    heading: () => ({ label: '', quote: null }),
    phrase: () => '',
    outline: 'words',
  };
  const target: CommentTargetKind = { title: (path) => path, opens: () => null };
  const apply = () => {};

  it('fails the message blocks on a kind another pack holds, naming both owners', async () => {
    const at = '@/pages/ChatAgent/components/messageList/blockKinds';
    packs([['p', blocks('mine')], ['q', blocks('mine')]]);
    await expect(import(at)).rejects.toThrow('message blocks: "mine" is claimed by p and by q');
  });

  it('fails the side-channel artifacts on a type base or another pack holds', async () => {
    const at = '@/pages/ChatAgent/session/stream/sideChannelArtifact';
    packs([], [['p', { artifacts: { file_operation: apply } }]]);
    await expect(import(at)).rejects.toThrow('side-channel artifacts: "file_operation" is claimed by base and by p');
    packs([], [['p', { artifacts: { mine: apply } }], ['q', { artifacts: { mine: apply } }]]);
    await expect(import(at)).rejects.toThrow('side-channel artifacts: "mine" is claimed by p and by q');
  });

  it('fails the comment anchors on a kind base or another pack holds', async () => {
    const at = '@/pages/ChatAgent/components/artifactComments/anchorKinds';
    packs([], [], [['p', { anchors: { element: facets } }]]);
    await expect(import(at)).rejects.toThrow('comment anchors: "element" is claimed by base and by p');
    packs([], [], [['p', { anchors: { mine: facets } }], ['q', { anchors: { mine: facets } }]]);
    await expect(import(at)).rejects.toThrow('comment anchors: "mine" is claimed by p and by q');
  });

  it('fails the comment targets on a kind base or another pack holds', async () => {
    const at = '@/pages/ChatAgent/components/artifactComments/commentTargets';
    packs([], [], [['p', { targets: { file: target } }]]);
    await expect(import(at)).rejects.toThrow('comment targets: "file" is claimed by base and by p');
    packs([], [], [['p', { targets: { drive: target } }]]);
    await expect(import(at)).rejects.toThrow('comment targets: "drive" is claimed by base and by p');
    packs([], [], [['p', { targets: { mine: target } }], ['q', { targets: { mine: target } }]]);
    await expect(import(at)).rejects.toThrow('comment targets: "mine" is claimed by p and by q');
  });
});

describe('a pack that clashes around the thread\'s status', () => {
  function packs(
    chat: [string, ChatPart][] = [],
    stream: [string, ChatStreamPart][] = [],
    status: [string, ChatStatusPart][] = [],
    view: [string, ChatViewPart][] = [],
  ) {
    vi.resetModules();
    vi.doMock('virtual:packs/chat', () => ({ default: chat.map(([pack, part]) => ({ pack, part })) }));
    vi.doMock('virtual:packs/chatStream', () => ({ default: stream.map(([pack, part]) => ({ pack, part })) }));
    vi.doMock('virtual:packs/chatStatus', () => ({ default: status.map(([pack, part]) => ({ pack, part })) }));
    vi.doMock('virtual:packs/chatView', () => ({ default: view.map(([pack, part]) => ({ pack, part })) }));
  }
  const wakeups: WakeupRowKind = { trigger: () => '' };
  const Section = () => null;
  const chip = { face: () => ({ kind: 'status' as const, className: '', content: null }) };

  it('fails the wakeup kinds on one the server or another pack names', async () => {
    const at = '@/pages/ChatAgent/components/messageList/wakeupKinds';
    packs([['p', { wakeups: { cron: wakeups } }]]);
    await expect(import(at)).rejects.toThrow('wakeup row kinds: "cron" is claimed by base and by p');
    packs([['p', { wakeups: { mine: wakeups } }], ['q', { wakeups: { mine: wakeups } }]]);
    await expect(import(at)).rejects.toThrow('wakeup row kinds: "mine" is claimed by p and by q');
  });

  it("fails the wakeup kinds' words on one the server or another pack names, or a second reader of targets", async () => {
    const at = '@/pages/ChatAgent/utils/wakeupKinds';
    const kind = { trigger: () => '' };
    const targets = { kind: 'mine', fields: () => ({}) };
    const parts = (entries: [string, WakeupsPart][]) => {
      vi.resetModules();
      vi.doMock('virtual:packs/wakeups', () => ({ default: entries.map(([pack, part]) => ({ pack, part })) }));
    };
    parts([['p', { kinds: { at: kind } }]]);
    await expect(import(at)).rejects.toThrow('wakeup kinds: "at" is claimed by base and by p');
    parts([['p', { kinds: { mine: kind } }], ['q', { kinds: { mine: kind } }]]);
    await expect(import(at)).rejects.toThrow('wakeup kinds: "mine" is claimed by p and by q');
    parts([['p', { legacyTarget: targets }], ['q', { legacyTarget: targets }]]);
    await expect(import(at)).rejects.toThrow('wakeup targets: "market_target" is claimed by p and by q');
  });

  it('fails the refreshes on a tool base or another pack holds', async () => {
    const at = '@/pages/ChatAgent/session/stream/processStreamEvent';
    packs([], [['p', { refreshOnResult: { schedule_wakeup: 'refreshCommands' } }]]);
    await expect(import(at)).rejects.toThrow('refresh on result: "schedule_wakeup" is claimed by base and by p');
    packs([], [['p', { refreshOnResult: { mine: 'refreshWakeups' } }], ['q', { refreshOnResult: { mine: 'refreshWakeups' } }]]);
    await expect(import(at)).rejects.toThrow('refresh on result: "mine" is claimed by p and by q');
    packs([], [['p', { refreshOnArtifact: { mine: 'refreshWakeups' } }], ['q', { refreshOnArtifact: { mine: 'refreshWakeups' } }]]);
    await expect(import(at)).rejects.toThrow('refresh on artifact: "mine" is claimed by p and by q');
  });

  it('fails the Status panel on a section base holds, or an anchor that names nothing', async () => {
    const at = '@/pages/ChatAgent/components/StatusPanel';
    packs([], [], [['p', { sections: [{ id: 'plan', place: 'end', Section }] }]]);
    await expect(import(at)).rejects.toThrow('status sections: "plan" is claimed by base and by p');
    packs([], [], [['p', { sections: [{ id: 'mine', place: { after: 'nothing' }, Section }] }]]);
    await expect(import(at)).rejects.toThrow('status sections: p places "mine" next to "nothing", which nothing holds');
  });

  it('fails the thread readings on a key two packs supply', async () => {
    packs([], [], [], [['p', { readings: ['quotes'] as never }], ['q', { readings: ['quotes'] as never }]]);
    await expect(import('@/pages/ChatAgent/components/chatView/packProviders')).rejects.toThrow('thread readings: "quotes" is claimed by p and by q');
  });

  it('fails the tray on a chip two packs draw', async () => {
    packs([], [], [], [['p', { chips: { watch: chip } }], ['q', { chips: { watch: chip } }]]);
    await expect(import('@/pages/ChatAgent/components/chatView/trayFaces')).rejects.toThrow('tray chips: "watch" is claimed by p and by q');
  });
});

describe('a pack that clashes on approvals or page actions', () => {
  function packs(chat: [string, ChatPart][] = [], panel: [string, FilePanelPart][] = []) {
    vi.resetModules();
    vi.doMock('virtual:packs/chat', () => ({ default: chat.map(([pack, part]) => ({ pack, part })) }));
    vi.doMock('virtual:packs/filePanel', () => ({ default: panel.map(([pack, part]) => ({ pack, part })) }));
  }
  const Card = () => null;
  const Offer = () => null;
  const actions = (key: string) => ({ tabs: {}, bodies: {}, pageActions: [{ key, Action: Card }], appActions: [{ key, Offer }] });

  it('fails the approval cards on a field two packs claim', async () => {
    packs([['p', { approvals: { order: Card } }], ['q', { approvals: { order: Card } }]]);
    await expect(import('@/pages/ChatAgent/components/ToolApprovalCard')).rejects.toThrow('chat.approvals: "order" is claimed by p and by q');
  });

  it("fails an app card's actions on a key two packs use", async () => {
    packs([['p', { appActions: [{ key: 'pin', Offer }] }], ['q', { appActions: [{ key: 'pin', Offer }] }]]);
    await expect(import('@/pages/ChatAgent/components/charts/InlinePreviewCard')).rejects.toThrow('chat.appActions: "pin" is claimed by p and by q');
  });

  it("fails the panel's page and app actions on a key two packs use", async () => {
    packs([], [['p', actions('pin')], ['q', actions('pin')]]);
    await expect(import('@/pages/ChatAgent/components/filePanel/packActions')).rejects.toThrow('file panel page actions: "pin" is claimed by p and by q');
  });
});

describe('a pack that clashes in the command palette', () => {
  function packs(kinds: [string, PaletteKindsPart][], entries: [string, PalettePart][] = []) {
    vi.resetModules();
    vi.doMock('virtual:packs/paletteKinds', () => ({ default: kinds.map(([pack, part]) => ({ pack, part })) }));
    vi.doMock('virtual:packs/palette', () => ({ default: entries.map(([pack, part]) => ({ pack, part })) }));
  }
  const entry: PaletteKindEntry = {
    words: () => ({ kind: '', prefix: '', placeholder: '', group: '', hint: null }),
    useFind: () => ({ hits: [], recent: [], loading: false, waits: false }),
  };
  const prefixes = '@/components/CommandPalette/prefixes';
  const entries = '@/components/CommandPalette/packKinds';

  it('fails the kinds on one base or another pack holds, naming both owners', async () => {
    packs([['p', { kinds: [{ kind: 'files', prefix: '%', place: 'end' }] }]]);
    await expect(import(prefixes)).rejects.toThrow('palette kinds: "files" is claimed by base and by p');
    packs([['p', { kinds: [{ kind: 'mine', prefix: '%', place: 'end' }] }], ['q', { kinds: [{ kind: 'mine', prefix: '^', place: 'end' }] }]]);
    await expect(import(prefixes)).rejects.toThrow('palette kinds: "mine" is claimed by p and by q');
  });

  it('fails the prefixes on one base or another pack holds, or one longer than a character', async () => {
    packs([['p', { kinds: [{ kind: 'mine', prefix: '#', place: 'end' }] }]]);
    await expect(import(prefixes)).rejects.toThrow('palette prefixes: "#" is claimed by base and by p');
    packs([['p', { kinds: [{ kind: 'mine', prefix: '%', place: 'end' }] }], ['q', { kinds: [{ kind: 'yours', prefix: '%', place: 'end' }] }]]);
    await expect(import(prefixes)).rejects.toThrow('palette prefixes: "%" is claimed by p and by q');
    packs([['p', { kinds: [{ kind: 'mine', prefix: '%%', place: 'end' }] }]]);
    await expect(import(prefixes)).rejects.toThrow('palette prefixes: p gives "mine" the prefix "%%", not one character');
  });

  it('fails the kinds on an anchor that names nothing', async () => {
    packs([['p', { kinds: [{ kind: 'mine', prefix: '%', place: { after: 'nothing' } }] }]]);
    await expect(import(prefixes)).rejects.toThrow('palette kinds: p places "mine" next to "nothing", which nothing holds');
  });

  it("fails an entry two packs draw, one for a view's name, and a kind with a prefix or an entry but not both", async () => {
    const mine: [string, PaletteKindsPart] = ['p', { kinds: [{ kind: 'mine', prefix: '%', place: 'end' }] }];
    packs([mine], [['p', { kinds: { mine: entry } }], ['q', { kinds: { mine: entry } }]]);
    await expect(import(entries)).rejects.toThrow('palette kinds: "mine" is claimed by p and by q');
    packs([], [['p', { kinds: { about: entry } }]]);
    await expect(import(entries)).rejects.toThrow('palette kinds: "about" is claimed by base and by p');
    packs([mine]);
    await expect(import(entries)).rejects.toThrow('palette kinds: "mine" has a prefix and nothing that draws it');
    packs([], [['p', { kinds: { mine: entry } }]]);
    await expect(import(entries)).rejects.toThrow('palette kinds: p draws "mine", which no pack gives a prefix');
  });
});

describe('a pack that clashes in the menu bar or its settings', () => {
  function packs(menubar: [string, MenubarPart][], desktop: [string, DesktopSettingsPart][] = [], settings: [string, SettingsPart][] = []) {
    vi.resetModules();
    vi.doMock('virtual:packs/menubar', () => ({ default: menubar.map(([pack, part]) => ({ pack, part })) }));
    vi.doMock('virtual:packs/desktopSettings', () => ({ default: desktop.map(([pack, part]) => ({ pack, part })) }));
    vi.doMock('virtual:packs/settings', () => ({ default: settings.map(([pack, part]) => ({ pack, part })) }));
  }
  const Part = () => null;

  it('fails the sections on one base or another pack draws', async () => {
    packs([['p', { sections: { agent: Part } }]]);
    await expect(import('@/pages/DesktopMenubar/menubarParts')).rejects.toThrow('menu bar sections: "agent" is claimed by base and by p');
    packs([['p', { sections: { market: Part } }], ['q', { sections: { market: Part } }]]);
    await expect(import('@/pages/DesktopMenubar/menubarParts')).rejects.toThrow('menu bar sections: "market" is claimed by p and by q');
  });

  it('fails the defaults on a field two packs set, and the labels on a section two name', async () => {
    packs([], [['p', { defaults: { panel: { watchlistRows: 3 } } }], ['q', { defaults: { panel: { watchlistRows: 4 } } }]]);
    await expect(import('@/lib/desktopSettings')).rejects.toThrow('desktop panel defaults: "watchlistRows" is claimed by p and by q');
    packs([], [['p', { sections: { agent: { labelKey: 'x' } } }]]);
    await expect(import('@/lib/desktopSettings')).rejects.toThrow('desktop panel sections: "agent" is claimed by base and by p');
  });

  it('fails the Desktop rows on an id base holds, or an anchor that names nothing', async () => {
    packs([], [], [['p', { panels: {}, desktopRows: [{ id: 'logo', group: 'menubar', place: 'end', Row: Part }] }]]);
    await expect(import('@/pages/Settings/panels/desktopRows')).rejects.toThrow('desktop menubar rows: "logo" is claimed by base and by p');
    packs([], [], [['p', { panels: {}, desktopRows: [{ id: 'mine', group: 'panel', place: { after: 'icon' }, Row: Part }] }]]);
    await expect(import('@/pages/Settings/panels/desktopRows')).rejects.toThrow('desktop panel rows: p places "mine" next to "icon", which nothing holds');
  });
});

describe('a pack that clashes in automations', () => {
  interface Parts {
    triggers?: [string, AutomationTriggersPart][];
    forms?: [string, AutomationFormsPart][];
    views?: [string, AutomationsPart][];
    cards?: [string, AutomationCardsPart][];
  }
  function packs({ triggers = [], forms = [], views = [], cards = [] }: Parts) {
    vi.resetModules();
    const entries = <T,>(parts: [string, T][]) => ({ default: parts.map(([pack, part]) => ({ pack, part })) });
    vi.doMock('virtual:packs/automationTriggers', () => entries(triggers));
    vi.doMock('virtual:packs/automationForms', () => entries(forms));
    vi.doMock('virtual:packs/automations', () => entries(views));
    vi.doMock('virtual:packs/automationCards', () => entries(cards));
  }
  const kind = (extra: Partial<TriggerKindEntry> = {}): TriggerKindEntry => ({
    place: 'end', labelKey: 'x', line: () => '', sentence: () => '', ...extra,
  });
  const form: TriggerForm = {
    defaults: {}, read: () => ({}), fields: [], validate: () => null, body: () => ({}), update: () => ({}),
  };
  const Part = () => null;
  const view: TriggerView = { Mark: Part, cadenceKey: 'x', Fields: Part, Readout: Part };
  const template = { nameKey: 'x', descriptionKey: 'y', icon: LayoutDashboard, runsIn: 'all' as const, defaults: {} };
  const kinds = '@/pages/Automations/utils/triggerKinds';
  const forms = '@/pages/Automations/utils/triggerForms';
  const views = '@/pages/Automations/triggerViews';
  const cards = '@/pages/ChatAgent/components/charts/automationCardKinds';

  it('fails the trigger types on one base or another pack holds, or an anchor that names nothing', async () => {
    packs({ triggers: [['p', { kinds: { cron: kind() } }]] });
    await expect(import(kinds)).rejects.toThrow('automation trigger types: "cron" is claimed by base and by p');
    packs({ triggers: [['p', { kinds: { mine: kind() } }], ['q', { kinds: { mine: kind() } }]] });
    await expect(import(kinds)).rejects.toThrow('automation trigger types: "mine" is claimed by p and by q');
    packs({ triggers: [['p', { kinds: { mine: kind({ place: { after: 'nothing' } }) } }]] });
    await expect(import(kinds)).rejects.toThrow('automation trigger picker: p places "mine" next to "nothing", which nothing holds');
  });

  it('fails a form for a type no pack declares, a base one, and a declared type no form reads', async () => {
    packs({ forms: [['p', { kinds: { mine: form } }]] });
    await expect(import(forms)).rejects.toThrow('automation trigger forms: p reads "mine", which no pack declares');
    packs({ forms: [['p', { kinds: { once: form } }]] });
    await expect(import(forms)).rejects.toThrow('automation trigger forms: "once" is claimed by base and by p');
    packs({ triggers: [['p', { kinds: { mine: kind() } }]] });
    await expect(import(forms)).rejects.toThrow('automation trigger forms: "mine" is declared and no form reads it');
  });

  it('fails a view for a type no pack declares, a base one, and a declared type nothing draws', async () => {
    packs({ views: [['p', { views: { mine: view } }]] });
    await expect(import(views)).rejects.toThrow('automation trigger views: p draws "mine", which no pack declares');
    packs({ views: [['p', { views: { once: view } }]] });
    await expect(import(views)).rejects.toThrow('automation trigger views: "once" is claimed by base and by p');
    packs({ triggers: [['p', { kinds: { mine: kind() } }]] });
    await expect(import(views)).rejects.toThrow('automation trigger views: "mine" is declared and nothing draws it');
  });

  it("fails the cards' words for a type no pack declares, or a base one", async () => {
    packs({ cards: [['p', { kinds: { mine: { nounKey: 'x' } } }]] });
    await expect(import(cards)).rejects.toThrow('automation card kinds: p words "mine", which no pack declares');
    packs({ cards: [['p', { kinds: { cron: { nounKey: 'x' } } }]] });
    await expect(import(cards)).rejects.toThrow('automation card kinds: "cron" is claimed by base and by p');
  });

  it("fails a template on the blank start's id, and a moment on a base one's", async () => {
    packs({ forms: [['p', { templates: [{ ...template, id: 'custom', place: { menu: 'end', starters: 'end' } }] }]] });
    await expect(import('@/pages/Automations/utils/templates')).rejects.toThrow('automation templates: "custom" is claimed by base and by p');
    packs({ forms: [['p', { moments: [{ id: 'inAnHour', labelKey: 'x', at: (now) => now }] }]] });
    await expect(import('@/pages/Automations/utils/quickPicks')).rejects.toThrow('automation moments: "inAnHour" is claimed by base and by p');
  });
});

describe('a pack that clashes in the app bridge', () => {
  function packs(protocol: [string, BridgeProtocolPart][], bridge: [string, BridgePart][] = []) {
    vi.resetModules();
    vi.doMock('virtual:packs/bridgeProtocol', () => ({ default: protocol.map(([pack, part]) => ({ pack, part })) }));
    vi.doMock('virtual:packs/bridge', () => ({ default: bridge.map(([pack, part]) => ({ pack, part })) }));
  }
  const scope = (name: string, extra: Partial<PackBridgeScope> = {}): PackBridgeScope => ({
    scope: name, askFirst: false, labelKey: 'x', place: 'end', ...extra,
  });
  const method = (name: string): MethodEntry => ({ scope: name, kind: 'read', run: () => Promise.resolve(null) });

  it('fails the scopes on one base or another pack holds, or an anchor that names nothing', async () => {
    packs([['p', { scopes: [scope('threads')] }]]);
    await expect(import('@/lib/appBridge/protocol')).rejects.toThrow('bridge scopes: "threads" is claimed by base and by p');
    packs([['p', { scopes: [scope('gauges')] }], ['q', { scopes: [scope('gauges')] }]]);
    await expect(import('@/lib/appBridge/protocol')).rejects.toThrow('bridge scopes: "gauges" is claimed by p and by q');
    packs([['p', { scopes: [scope('gauges', { place: { after: 'nowhere' } })] }]]);
    await expect(import('@/lib/appBridge/protocol')).rejects.toThrow('bridge scopes: p places "gauges" next to "nowhere"');
  });

  it('fails the open targets on a kind base or another pack reads', async () => {
    const open = (kind: string) => ({ kind, path: () => null });
    packs([['p', { opens: [open('thread')] }]]);
    await expect(import('@/lib/appBridge/protocol')).rejects.toThrow('bridge open targets: "thread" is claimed by base and by p');
    packs([['p', { opens: [open('gauge')] }], ['q', { opens: [open('gauge')] }]]);
    await expect(import('@/lib/appBridge/protocol')).rejects.toThrow('bridge open targets: "gauge" is claimed by p and by q');
  });

  it('fails the methods on one base or another pack holds, or a scope nothing holds', async () => {
    packs([['p', { scopes: [scope('gauges')] }]], [['p', { methods: { 'threads.recent': method('gauges') } }]]);
    await expect(import('@/lib/appBridge/methods')).rejects.toThrow('bridge methods: "threads.recent" is claimed by base and by p');
    packs([['p', { scopes: [scope('gauges')] }]], [['p', { methods: { 'gauges.read': method('gauges') } }], ['q', { methods: { 'gauges.read': method('gauges') } }]]);
    await expect(import('@/lib/appBridge/methods')).rejects.toThrow('bridge methods: "gauges.read" is claimed by p and by q');
    packs([], [['p', { methods: { 'gauges.read': method('gauges') } }]]);
    await expect(import('@/lib/appBridge/methods')).rejects.toThrow('p gates the method "gauges.read" on the scope "gauges", which nothing holds');
  });
});
