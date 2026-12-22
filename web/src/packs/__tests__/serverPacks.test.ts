import { describe, expect, it } from 'vitest';
import { offeredPacks } from '../offered';
import { openingPathFor, PACK_ROUTES } from '@/lib/appRoutes';
import { NAV_ITEMS } from '@/components/nav/navItems';
import { welcomeFor } from '@/pages/Onboarding/registry/welcome';
import { announcementsFor, deployedIntrosFor, deployedTasksFor } from '@/pages/Onboarding/registry';
import { PACK_SECTION_OWNERS, searchableSettings, sectionShown, type Section } from '@/pages/Settings/sections';
import { desktopRowsFor } from '@/pages/Settings/panels/desktopRows';
import { sectionLabelKey } from '@/lib/desktopSettings';
import { pluginPartsFor } from '@/pages/Plugins/packParts';
import { kindOfPrefix } from '@/components/CommandPalette/prefixes';
import { menubarPartsFor, menubarSection } from '@/pages/DesktopMenubar/menubarParts';
import { triggerChoicesFor } from '@/pages/Automations/utils/triggerKinds';
import { templatesFor } from '@/pages/Automations/utils/templates';
import { quickPicks } from '@/pages/Automations/utils/quickPicks';
import { drawsChip } from '@/pages/ChatAgent/components/chatView/trayFaces';
import { pageActionsFor, APP_ACTIONS } from '@/pages/ChatAgent/components/filePanel/packActions';
import { liveViewsFor } from '@/pages/ChatAgent/components/filePanel/tabKinds';
import { offeredScopes, SCOPES } from '@/lib/appBridge/protocol';
import { methodEntry } from '@/lib/appBridge/methods';
import { AFTER_SETUP_PATH, afterSetupPathFor } from '@/pages/Setup/answers/afterSetup';
import { INLINE_ARTIFACT_MAP } from '@/pages/ChatAgent/components/charts/InlineArtifactCards';
import { packWakeupKind } from '@/pages/ChatAgent/components/messageList/wakeupKinds';
import { triggerKind } from '@/pages/Automations/utils/triggerKinds';

/**
 * One finance bundle, two servers: one that runs finance and one that runs no
 * pack. Each registry that is an entry point offers finance's part only to the
 * first; what draws data that already exists answers the same for both.
 */

const FINANCE = offeredPacks(['finance']);
const NONE = offeredPacks([]);

/** `fewer` is `more` less some entries, in the same order. */
function dropsSome<T>(more: readonly T[], fewer: readonly T[]) {
  expect(fewer.length).toBeLessThan(more.length);
  expect(more.filter((entry) => fewer.includes(entry))).toEqual(fewer);
}

describe('a finance bundle on a server that runs finance, and on one that runs none', () => {
  it('routes, nav items and the opening path', () => {
    const financeSections = PACK_ROUTES.filter(({ pack }) => pack === 'finance').map(({ section }) => section);
    expect(financeSections).toEqual(expect.arrayContaining(['dashboard', 'market', 'orders', 'news']));
    // Main draws a pack's routes only while it is offered, and the catch-all sends the rest to the opening path.
    expect(PACK_ROUTES.every(({ pack }) => FINANCE.has(pack) && !NONE.has(pack))).toBe(true);
    expect(NAV_ITEMS.filter((item) => item.pack && !NONE.has(item.pack)).map((item) => item.key)).toEqual(
      expect.arrayContaining(['/dashboard', '/market']),
    );
    expect(openingPathFor(FINANCE)).toBe('/dashboard');
    expect(openingPathFor(NONE)).toBe('/chat');
    // Setup hands over to finance's welcome flow, and without it to the opening page.
    expect(AFTER_SETUP_PATH).toBe('/welcome');
    expect(afterSetupPathFor(FINANCE)).toBe('/welcome');
    expect(afterSetupPathFor(NONE)).toBe('/chat');
  });

  it('the welcome flow, intros, checklist and announcements', () => {
    expect(welcomeFor(FINANCE)).not.toBeNull();
    expect(welcomeFor(NONE)).toBeNull();
    const ids = (list: readonly { id: string }[]) => list.map(({ id }) => id);
    dropsSome(ids(deployedIntrosFor(FINANCE)), ids(deployedIntrosFor(NONE)));
    expect(ids(deployedIntrosFor(NONE))).not.toContain('market');
    dropsSome(ids(deployedTasksFor(FINANCE)), ids(deployedTasksFor(NONE)));
    const keys = (offered: typeof FINANCE) => announcementsFor(offered).map(({ key }) => key);
    expect(keys(NONE).every((key) => keys(FINANCE).includes(key))).toBe(true);
  });

  it('settings sections, searchable settings and desktop rows', () => {
    const owned = [...PACK_SECTION_OWNERS].filter(([, pack]) => pack === 'finance').map(([id]) => id as Section);
    expect(owned.length).toBeGreaterThan(0);
    expect(owned.some((section) => sectionShown(section, FINANCE))).toBe(true);
    expect(owned.some((section) => sectionShown(section, NONE))).toBe(false);
    const anchors = (offered: typeof FINANCE) => searchableSettings(true, () => true, offered).map(({ anchor }) => anchor);
    dropsSome(anchors(FINANCE), anchors(NONE));
    const rows = (offered: typeof FINANCE) => Object.values(desktopRowsFor(offered)).flat().map(({ id }) => id);
    dropsSome(rows(FINANCE), rows(NONE));
    expect(sectionLabelKey('market', FINANCE)).toBe('settings:desktop.section.market');
    expect(sectionLabelKey('market', NONE)).toBeNull();
    expect(sectionLabelKey('agent', NONE)).not.toBeNull();
  });

  it('the Plugins page parts', () => {
    const count = (offered: typeof FINANCE) => {
      const parts = pluginPartsFor(offered);
      return parts.toolBadges.length + parts.serverSwitches.length + Object.keys(parts.blocks).length + parts.brokerageTabs.length;
    };
    expect(count(FINANCE)).toBeGreaterThan(0);
    expect(count(NONE)).toBe(0);
  });

  it('the palette’s ticker kind', () => {
    expect(kindOfPrefix('$', FINANCE)).toBe('tickers');
    expect(kindOfPrefix('$', NONE)).toBeUndefined();
  });

  it('the menu bar’s sections, providers, footers and tray', () => {
    expect(menubarSection('market', FINANCE)).not.toBeNull();
    expect(menubarSection('market', NONE)).toBeNull();
    expect(menubarSection('agent', NONE)).not.toBeNull();
    const none = menubarPartsFor(NONE);
    expect(none.providers.length + none.footers.length + none.trays.length).toBe(0);
  });

  it('the trigger picker, templates and moments', () => {
    const choices = (offered: typeof FINANCE) => triggerChoicesFor(offered).map(({ id }) => id);
    expect(choices(FINANCE)).toContain('price');
    dropsSome(choices(FINANCE), choices(NONE));
    const templates = (offered: typeof FINANCE) => templatesFor(offered).all.map(({ id }) => id);
    expect(templates(FINANCE)).toContain('price_alert');
    dropsSome(templates(FINANCE), templates(NONE));
    const now = new Date('2026-06-01T12:00:00Z');
    const moments = (offered: typeof FINANCE) => quickPicks(now, 'America/New_York', offered).map(({ id }) => id);
    expect(moments(FINANCE)).toContain('beforeOpen');
    expect(moments(NONE)).not.toContain('beforeOpen');
    expect(moments(NONE).length).toBeGreaterThan(0);
  });

  it('the composer’s watch chip', () => {
    expect(drawsChip('watch', FINANCE)).toBe(true);
    expect(drawsChip('watch', NONE)).toBe(false);
  });

  it('page and app actions, and the file panel’s launchers', () => {
    expect(pageActionsFor(FINANCE).length).toBeGreaterThan(0);
    expect(pageActionsFor(NONE)).toEqual([]);
    // AppOffers keeps an action whose pack is offered; each carries its pack for that.
    expect(APP_ACTIONS.every(({ pack }) => FINANCE.has(pack) && !NONE.has(pack))).toBe(true);
    const views = (offered: typeof FINANCE) => liveViewsFor(offered).map((view) => ('base' in view ? view.base : view.pack.key));
    dropsSome(views(FINANCE), views(NONE));
  });

  it('bridge scopes a page is offered and the methods it may call', () => {
    expect(offeredScopes(SCOPES, FINANCE)).toEqual(SCOPES);
    const none = offeredScopes(SCOPES, NONE);
    expect(none).not.toContain('quotes');
    expect(none).toContain('threads');
    expect(methodEntry('quotes.get', FINANCE)).not.toBeNull();
    expect(methodEntry('quotes.get', NONE)).toBeNull();
  });

  it('still draws a stored card, a wakeup row and an automation line, whatever the server runs', () => {
    // These registries take no offered set: an old thread renders as it was.
    expect(INLINE_ARTIFACT_MAP.quote).toBeDefined();
    expect(packWakeupKind('price')).toBeDefined();
    expect(triggerKind('price')).toBeDefined();
  });
});
