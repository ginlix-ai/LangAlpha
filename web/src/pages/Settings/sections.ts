import type { ComponentType } from 'react';
import {
  AppWindow,
  Bot,
  CircleUser,
  Cpu,
  CreditCard,
  FlaskConical,
  Globe,
  MessageSquare,
  Palette,
  Plug,
  Server,
  ServerCog,
  SlidersHorizontal,
} from 'lucide-react';
import settingsMetaParts from 'virtual:packs/settingsMeta';
import { isPlatformMode } from '@/config/hostMode';
import { canDesktopSettings } from '@/lib/desktop';
import { readPortalPage } from '@/components/AccountPortal/portalPaths';
import { KeyOwners, mergeSlot, type Placed } from '@/packs/merge';
import { BASE_OWNER, PackClash } from '@/packs/types';
import { BUILD_PACKS, ownerOffered, type OfferedPacks } from '@/packs/offered';

export interface SectionMeta {
  labelKey: string;
  /** What the section holds, in a line under its title. */
  descKey: string;
  icon: ComponentType<{ className?: string }>;
  /** Points into the hosted account console, which a self-hosted build has none of. */
  platformOnly?: boolean;
  /** Settings the desktop shell keeps, so drawn only in a shell that can read and write them. */
  desktopOnly?: boolean;
  /** What a hosted server's operator decides, so only a self-hosted build shows it. */
  selfHostedOnly?: boolean;
  /** Only a way out to the account portal: the portal page (a path in the
   *  portal) that takes its place once the portal has listed its own pages,
   *  which then open inside Settings. */
  portalPage?: string;
}

/**
 * The Settings page's own sections, keyed by the `?tab=` values links already
 * carry: `model` kept its name when the page was regrouped, so every link
 * written before still lands.
 */
const BASE_SECTIONS = {
  account: { labelKey: 'settings:section.account', descKey: 'settings:definition.account', icon: CircleUser },
  plan: { labelKey: 'settings:section.plan', descKey: 'settings:definition.plan', icon: CreditCard, platformOnly: true, portalPage: '/billing' },
  general: { labelKey: 'settings:section.general', descKey: 'settings:definition.general', icon: SlidersHorizontal },
  appearance: { labelKey: 'settings:section.appearance', descKey: 'settings:definition.appearance', icon: Palette },
  chat: { labelKey: 'settings:section.chat', descKey: 'settings:definition.chat', icon: MessageSquare },
  // An HTML file's glyph everywhere else in the app (`fileKindIcon('page')`).
  artifacts: { labelKey: 'settings:section.artifacts', descKey: 'settings:definition.artifacts', icon: Globe },
  desktop: { labelKey: 'settings:section.desktop', descKey: 'settings:definition.desktop', icon: AppWindow, desktopOnly: true },
  agent: { labelKey: 'settings:section.agent', descKey: 'settings:definition.agent', icon: Bot },
  // The glyph the workspace gallery's computer menu names them by.
  computers: { labelKey: 'settings:section.computers', descKey: 'settings:definition.computers', icon: Server },
  model: { labelKey: 'settings:section.model', descKey: 'settings:definition.model', icon: Cpu },
  server: { labelKey: 'settings:section.server', descKey: 'settings:definition.server', icon: ServerCog, selfHostedOnly: true },
  integrations: { labelKey: 'settings:section.integrations', descKey: 'settings:definition.integrations', icon: Plug, platformOnly: true, portalPage: '/integrations' },
  experiments: { labelKey: 'settings:section.experiments', descKey: 'settings:definition.experiments', icon: FlaskConical },
} satisfies Record<string, SectionMeta>;

export type BaseSection = keyof typeof BASE_SECTIONS;

/** A section base draws, or one a pack's `settingsMeta` adds. */
export type Section = BaseSection | (string & {});

export function isBaseSection(section: Section): section is BaseSection {
  return Object.hasOwn(BASE_SECTIONS, section);
}

export type SettingsGroupId = 'account' | 'app' | 'agent' | 'labs';

interface SettingsGroup<S extends Section = Section> {
  id: SettingsGroupId;
  labelKey: string;
  sections: readonly S[];
  /** Where the account portal's pages for the account itself join the
   *  group. The portal's other groups come after every group here. */
  portalAfter?: S;
  /** Base's own place for them, where a pack moved them after a section of its own. */
  basePortalAfter?: S;
}

/** The rail's groups as base draws them. */
const BASE_GROUPS = [
  { id: 'account', labelKey: 'settings:group.account', sections: ['account', 'plan'], portalAfter: 'account' },
  { id: 'app', labelKey: 'settings:group.app', sections: ['general', 'appearance', 'chat', 'artifacts', 'desktop'] },
  { id: 'agent', labelKey: 'settings:group.agent', sections: ['agent', 'computers', 'model', 'server', 'integrations'] },
  { id: 'labs', labelKey: 'settings:group.labs', sections: ['experiments'] },
] as const satisfies readonly SettingsGroup<BaseSection>[];

/**
 * Each selected pack's sections placed in their groups, with the pack that
 * adds each. A pack may move the account portal's pages after a section of
 * its own, once per group.
 */
function mergeSections() {
  const owners = new KeyOwners('settings sections');
  const sectionOwners = new Map<string, string>();
  for (const id of Object.keys(BASE_SECTIONS)) owners.claim(id, BASE_OWNER);
  const meta: Record<string, SectionMeta> = {};
  const placed = new Map<SettingsGroupId, Placed<string>[]>();
  const portalAnchors = new Map<SettingsGroupId, { pack: string; section: string }>();
  for (const { pack, part } of settingsMetaParts) {
    for (const [id, { group, place, portalAnchor, ...sectionMeta }] of Object.entries(part.sections ?? {})) {
      owners.claim(id, pack);
      const base = BASE_GROUPS.find((g) => g.id === group);
      if (!base) throw new PackClash(`settings sections: ${pack} puts "${id}" in the group "${group}", which nothing holds`);
      if (portalAnchor) {
        const prior = portalAnchors.get(group);
        if (!('portalAfter' in base)) throw new PackClash(`settings sections: ${pack} puts the portal's pages after "${id}", but the ${group} group takes none`);
        if (prior) throw new PackClash(`settings sections: the portal's place in the ${group} group is claimed by ${prior.pack} and by ${pack}`);
        portalAnchors.set(group, { pack, section: id });
      }
      meta[id] = sectionMeta;
      sectionOwners.set(id, pack);
      placed.set(group, [...(placed.get(group) ?? []), { pack, place, entry: id }]);
    }
  }
  const groups: readonly SettingsGroup[] = BASE_GROUPS.map((group): SettingsGroup => ({
    id: group.id,
    labelKey: group.labelKey,
    sections: mergeSlot(`settings sections in ${group.id}`, group.sections, placed.get(group.id) ?? [], (id) => id),
    portalAfter: portalAnchors.get(group.id)?.section ?? ('portalAfter' in group ? group.portalAfter : undefined),
    basePortalAfter: 'portalAfter' in group ? group.portalAfter : undefined,
  }));
  const all: Record<string, SectionMeta> = { ...BASE_SECTIONS, ...meta };
  // In drawn order, as the rail and the palette list them.
  const sections = Object.fromEntries(groups.flatMap((group) => group.sections.map((id) => [id, all[id]])));
  return { groups, sections, sectionOwners };
}

const merged = mergeSections();

export const SECTIONS: typeof BASE_SECTIONS & Readonly<Record<Section, SectionMeta>> =
  merged.sections as typeof BASE_SECTIONS & Readonly<Record<Section, SectionMeta>>;

/** The pack that adds each section base does not draw. */
export const PACK_SECTION_OWNERS: ReadonlyMap<string, string> = merged.sectionOwners;

/** The portal page that replaces the section once the portal has listed its
 *  pages, for a section that is only a way out to the portal. */
export function portalPageFor(section: Section): string | undefined {
  return SECTIONS[section].portalPage;
}

/** Whether this build draws the section, with these packs offered (a pack's section only while its pack is). */
export function sectionShown(section: Section, offered: OfferedPacks = BUILD_PACKS): boolean {
  const meta = SECTIONS[section];
  if (!ownerOffered(PACK_SECTION_OWNERS.get(section), offered)) return false;
  if (meta.desktopOnly && !canDesktopSettings()) return false;
  return isPlatformMode ? !meta.selfHostedOnly : !meta.platformOnly;
}

/** Whether the section is offered in Settings' rail, its search and the
 *  command palette: not one the portal's pages replace once they are listed. */
export function sectionOffered(section: Section, portalListed: boolean, offered: OfferedPacks = BUILD_PACKS): boolean {
  return sectionShown(section, offered) && !(portalListed && portalPageFor(section) !== undefined);
}

/** The rail's groups. `portalAfter` is where the account portal's pages for
 *  the account itself join the group; its other groups are the rail's last. */
export const GROUPS: readonly SettingsGroup[] = merged.groups;

/**
 * Where in `shown`, the group's sections the rail draws, the portal's pages
 * go: after the section a pack anchors them to, after base's own anchor when
 * that one is not drawn (its pack not offered), else last.
 */
export function portalIndex(group: SettingsGroup, shown: readonly Section[]): number {
  for (const anchor of [group.portalAfter, group.basePortalAfter]) {
    const at = anchor === undefined ? -1 : shown.indexOf(anchor);
    if (at >= 0) return at + 1;
  }
  return shown.length;
}

/**
 * One setting: the section it lives in, the anchor its row carries, and the
 * name and line it is drawn with. The rows take their copy from here, so the
 * search finds a setting by exactly the words its row shows.
 */
export interface SettingEntry {
  section: Section;
  anchor: string;
  labelKey: string;
  descKey?: string;
  /** Drawn only in the desktop app, so only found there. A whole section's
   *  rows are kept out by the section's own flag. */
  desktopOnly?: boolean;
  /** Drawn only in the Models section's advanced view, which opening it turns on. */
  advanced?: boolean;
  /** Drawn only while this feature flag is on, so only found then. */
  feature?: string;
  /** Other names the search finds this row by, though the row does not show
   *  them: rows drawn only some of the time beside it, so a search never opens
   *  on a row that is not there, or the name of the group the row sits in. */
  alsoKeys?: readonly string[];
}

interface BaseSettingEntry extends SettingEntry {
  section: BaseSection;
}

const BASE_SETTINGS = {
  photo: { section: 'account', anchor: 'photo', labelKey: 'settings:photo', descKey: 'settings:photoDesc' },
  name: { section: 'account', anchor: 'name', labelKey: 'common.name', descKey: 'settings:nameDesc' },
  email: { section: 'account', anchor: 'email', labelKey: 'common.email', descKey: 'settings:emailCannotBeChanged' },
  logout: { section: 'account', anchor: 'sign-out', labelKey: 'account.logout', descKey: 'settings:logoutDesc' },
  plan: { section: 'plan', anchor: 'plan', labelKey: 'settings:planUsage.plan', descKey: 'settings:planUsage.planDesc' },
  usage: { section: 'plan', anchor: 'usage', labelKey: 'settings:planUsage.usage', descKey: 'settings:planUsage.usageDesc' },
  billing: { section: 'plan', anchor: 'billing', labelKey: 'settings:planUsage.billing', descKey: 'settings:planUsage.billingDesc' },
  language: { section: 'general', anchor: 'language', labelKey: 'settings:locale', descKey: 'settings:localeDesc' },
  timezone: { section: 'general', anchor: 'timezone', labelKey: 'settings:timezone', descKey: 'settings:timezoneDesc' },
  linkTarget: { section: 'general', anchor: 'link-target', labelKey: 'settings:shareLinkOpen', descKey: 'settings:shareLinkOpenDesc', desktopOnly: true },
  guides: { section: 'general', anchor: 'guides', labelKey: 'welcome:onboarding.settings.sectionTitle', descKey: 'welcome:onboarding.settings.description' },
  // Drawn as Mode under the Theme heading, and still looked for as the theme.
  theme: { section: 'appearance', anchor: 'theme', labelKey: 'settings:themeMode', descKey: 'settings:themeDesc', alsoKeys: ['settings:theme'] },
  fontSize: { section: 'appearance', anchor: 'font-size', labelKey: 'settings:fontSize', descKey: 'settings:fontSizeDesc' },
  cardStyle: { section: 'appearance', anchor: 'card-style', labelKey: 'settings:cardStyle', descKey: 'settings:cardStyleDesc' },
  turnDisplay: { section: 'chat', anchor: 'stream-reasoning', labelKey: 'settings:turnDisplay', descKey: 'settings:turnDisplayDesc' },
  streamingMode: { section: 'chat', anchor: 'response-delivery', labelKey: 'settings:streamingMode', descKey: 'settings:streamingModeDesc' },
  toolCallLayout: { section: 'chat', anchor: 'tool-calls', labelKey: 'settings:toolCallLayout', descKey: 'settings:toolCallLayoutDesc' },
  replyScroll: { section: 'chat', anchor: 'reply-scroll', labelKey: 'settings:replyScroll', descKey: 'settings:replyScrollDesc' },
  composerTray: { section: 'chat', anchor: 'composer-tray', labelKey: 'settings:composerTray', descKey: 'settings:composerTrayDesc' },
  voiceInput: { section: 'chat', anchor: 'voice-input', labelKey: 'settings:voiceInput', descKey: 'settings:voiceInputDesc' },
  commentDestination: { section: 'artifacts', anchor: 'comment-destination', labelKey: 'settings:artifacts.destination', descKey: 'settings:artifacts.destinationDesc' },
  commentEnter: { section: 'artifacts', anchor: 'comment-enter', labelKey: 'settings:artifacts.enter', descKey: 'settings:artifacts.enterDesc' },
  artifactAnswers: { section: 'artifacts', anchor: 'artifact-answers', labelKey: 'settings:artifacts.answers', descKey: 'settings:artifacts.answersDesc' },
  notifyTurn: { section: 'desktop', anchor: 'notify-turn', labelKey: 'settings:desktop.notifyTurn', descKey: 'settings:desktop.notifyTurnDesc', alsoKeys: ['settings:desktop.notificationsGroup'] },
  notifyNeedsInput: { section: 'desktop', anchor: 'notify-needs-input', labelKey: 'settings:desktop.notifyNeedsInput', descKey: 'settings:desktop.notifyNeedsInputDesc', alsoKeys: ['settings:desktop.notificationsGroup'] },
  notifyWakeup: { section: 'desktop', anchor: 'notify-wakeup', labelKey: 'settings:desktop.notifyWakeup', descKey: 'settings:desktop.notifyWakeupDesc', alsoKeys: ['settings:desktop.notificationsGroup'] },
  notifyAutomation: { section: 'desktop', anchor: 'notify-automation', labelKey: 'settings:desktop.notifyAutomation', descKey: 'settings:desktop.notifyAutomationDesc', alsoKeys: ['settings:desktop.notificationsGroup'] },
  // The badge row under it is drawn only where the shell draws a badge.
  notifyStarted: { section: 'desktop', anchor: 'notify-started', labelKey: 'settings:desktop.notifyStarted', descKey: 'settings:desktop.notifyStartedDesc', alsoKeys: ['settings:desktop.notificationsGroup', 'settings:desktop.badge'] },
  // The rows under it are drawn only where the platform can do them.
  menubarIcon: { section: 'desktop', anchor: 'menubar-icon', labelKey: 'settings:desktop.menubarIcon', descKey: 'settings:desktop.menubarIconDesc', alsoKeys: ['settings:desktop.shortcut', 'settings:desktop.keepRunning', 'settings:desktop.openAtLogin'] },
  // Drawn while the icon is on, which it is by default.
  panelSections: { section: 'desktop', anchor: 'panel-sections', labelKey: 'settings:desktop.panelSections', descKey: 'settings:desktop.panelSectionsDesc', alsoKeys: ['settings:desktop.panelGroup'] },
  outputFormat: { section: 'agent', anchor: 'output-format', labelKey: 'settings:outputFormat', descKey: 'settings:outputFormatDesc' },
  researchDepth: { section: 'agent', anchor: 'research-depth', labelKey: 'settings:researchDepth', descKey: 'settings:researchDepthDesc' },
  reachingOut: { section: 'agent', anchor: 'reaching-out', labelKey: 'settings:reachingOut', descKey: 'settings:reachingOutDesc' },
  subagents: { section: 'agent', anchor: 'subagents', labelKey: 'settings:subagentsDefault', descKey: 'settings:subagentsDefaultDesc' },
  ownContext: { section: 'agent', anchor: 'own-context', labelKey: 'settings:ownContext', descKey: 'settings:ownContextDesc', feature: 'shared_workspaces_member_context' },
  othersCallBots: { section: 'agent', anchor: 'others-call-bots', labelKey: 'settings:othersCallBots', descKey: 'settings:othersCallBotsDesc', feature: 'bots_in_shared_workspaces' },
  approveHandoffs: { section: 'agent', anchor: 'approve-handoffs', labelKey: 'settings:autoApproveHandoffs', descKey: 'settings:autoApproveHandoffsDesc' },
  approveWorkspaces: { section: 'agent', anchor: 'approve-workspaces', labelKey: 'settings:autoApproveWorkspaceCreation', descKey: 'settings:autoApproveWorkspaceCreationDesc' },
  searchProvider: { section: 'agent', anchor: 'search-provider', labelKey: 'settings:searchProvider', descKey: 'settings:searchProviderDesc', alsoKeys: ['settings:searchDepth'] },
  // A machine's own settings are in the Computers panel each row opens, so
  // the list is what a search for one of them lands on.
  computers: {
    section: 'computers',
    anchor: 'computers',
    labelKey: 'settings:computers.list',
    descKey: 'computers:computer.computersDesc',
    alsoKeys: [
      'computer.card.spec',
      'computers:computer.card.storage',
      'computers:computer.alwaysOn',
      'computers:computer.filesBackup.label',
      'computers:computer.browserQuality.label',
      'computers:computer.makePrimary.button',
      'computers:computer.rename',
    ],
  },
  computerReadiness: { section: 'computers', anchor: 'computer-readiness', labelKey: 'settings:computers.readiness.title', descKey: 'settings:computers.readiness.desc', alsoKeys: ['settings:computers.readiness.saver', 'settings:computers.readiness.ready'] },
  newComputer: { section: 'computers', anchor: 'new-computer', labelKey: 'computer.newComputer' },
  modelAccess: { section: 'model', anchor: 'model-access', labelKey: 'modelAccess.title', descKey: 'models:modelAccess.description' },
  defaultModels: { section: 'model', anchor: 'default-models', labelKey: 'settings:defaultModels', descKey: 'settings:defaultModelsDesc' },
  defaultModelScope: { section: 'model', anchor: 'default-model-scope', labelKey: 'settings:defaultModelChange.scopeLabel', descKey: 'settings:defaultModelChange.scopeDesc' },
  // Drawn as Chat, Wakeups and so on under the Speed heading, names too bare
  // for a list of results.
  chatSpeed: { section: 'model', anchor: 'chat-speed', labelKey: 'settings:speed.chatResult', descKey: 'settings:speed.chatDesc' },
  wakeupSpeed: { section: 'model', anchor: 'wakeup-speed', labelKey: 'settings:speed.wakeupsResult', descKey: 'settings:speed.wakeupsDesc' },
  automationSpeed: { section: 'model', anchor: 'automation-speed', labelKey: 'settings:speed.automationsResult', descKey: 'settings:speed.automationsDesc' },
  backgroundSpeed: { section: 'model', anchor: 'background-speed', labelKey: 'settings:speed.backgroundResult', descKey: 'settings:speed.backgroundDesc' },
  quickAccess: { section: 'model', anchor: 'quick-access', labelKey: 'settings:starredModels', descKey: 'settings:starredModelsDesc' },
  modelDetail: { section: 'model', anchor: 'model-detail', labelKey: 'settings:modelTuning.showAdvanced', descKey: 'settings:modelTuning.showAdvancedDesc' },
  accountDefaults: { section: 'model', anchor: 'account-defaults', labelKey: 'settings:modelTuning.sectionDefaults', advanced: true },
  perModel: { section: 'model', anchor: 'per-model', labelKey: 'settings:modelTuning.perModel', descKey: 'settings:modelTuning.perModelDesc', advanced: true },
  routing: { section: 'model', anchor: 'routing', labelKey: 'settings:modelTuning.sectionRouting', descKey: 'settings:fallbackModels', advanced: true },
  agentLocation: { section: 'server', anchor: 'agent-location', labelKey: 'settings:server.location', descKey: 'settings:server.locationDesc' },
  marketDataKeys: { section: 'server', anchor: 'market-data', labelKey: 'setup:services.marketData', descKey: 'settings:server.marketDataDesc' },
  webSearchKeys: { section: 'server', anchor: 'web-search', labelKey: 'setup:services.webSearch', descKey: 'settings:server.webSearchDesc' },
  chatApps: { section: 'integrations', anchor: 'chat-apps', labelKey: 'settings:integrations.chatApps', descKey: 'settings:integrations.chatAppsDesc' },
  connectedApps: { section: 'integrations', anchor: 'connected-apps', labelKey: 'settings:integrations.connectedApps', descKey: 'settings:integrations.connectedAppsDesc' },
  experiments: { section: 'experiments', anchor: 'experiments', labelKey: 'settings:experiments', descKey: 'settings:experimentsIntro' },
} satisfies Record<string, BaseSettingEntry>;

/**
 * Base's settings and each selected pack's, in the order the command palette
 * lists them. Throws on an id or anchor two owners claim, and on a pack's
 * setting in a section nothing draws.
 */
function mergeSettings(): { settings: Readonly<Record<string, SettingEntry>>; owners: ReadonlyMap<string, string> } {
  const anchors = new KeyOwners('setting anchors');
  const owners = new Map<string, string>();
  for (const entry of Object.values(BASE_SETTINGS)) anchors.claim(entry.anchor, BASE_OWNER);
  const placed: Placed<[string, SettingEntry]>[] = [];
  for (const { pack, part } of settingsMetaParts) {
    for (const [id, { place, ...entry }] of Object.entries(part.settings ?? {})) {
      if (!Object.hasOwn(SECTIONS, entry.section)) {
        throw new PackClash(`searchable settings: ${pack} puts "${id}" in the section "${entry.section}", which nothing holds`);
      }
      anchors.claim(entry.anchor, pack);
      owners.set(entry.anchor, pack);
      placed.push({ pack, place, entry: [id, entry] });
    }
  }
  const settings = Object.fromEntries(mergeSlot<[string, SettingEntry]>('searchable settings', Object.entries(BASE_SETTINGS), placed, ([id]) => id));
  return { settings, owners };
}

const mergedSettings = mergeSettings();

export const SETTINGS: typeof BASE_SETTINGS & Readonly<Record<string, SettingEntry>> =
  mergedSettings.settings as typeof BASE_SETTINGS & Readonly<Record<string, SettingEntry>>;

/** The pack that adds each setting base does not hold, by anchor. */
const SETTING_OWNERS = mergedSettings.owners;

const ENTRIES: readonly SettingEntry[] = Object.values(SETTINGS);

/** The setting a URL hash names, if any. */
export function settingAt(hash: string): SettingEntry | undefined {
  const anchor = hash.replace(/^#/, '');
  return anchor ? ENTRIES.find((entry) => entry.anchor === anchor) : undefined;
}

/** Every setting the search can find on this surface, with these packs offered. */
export function searchableSettings(
  desktop: boolean,
  featureOn: (key: string) => boolean = () => true,
  offered: OfferedPacks = BUILD_PACKS,
): SettingEntry[] {
  return ENTRIES.filter(
    (entry) =>
      (desktop || !entry.desktopOnly) &&
      (!entry.feature || featureOn(entry.feature)) &&
      ownerOffered(SETTING_OWNERS.get(entry.anchor), offered) &&
      sectionShown(entry.section, offered),
  );
}

/**
 * The words a setting is found by: its name, what it does, its aliases and the
 * section it sits in. One list for every search over settings, so the page's
 * rail and the command palette find the same setting for the same words.
 */
export function settingSearchText(entry: SettingEntry, t: (key: string) => string): string {
  return [
    t(entry.labelKey),
    entry.descKey ? t(entry.descKey) : '',
    ...(entry.alsoKeys ?? []).map((key) => t(key)),
    t(SECTIONS[entry.section].labelKey),
  ].join(' ');
}

function asSection(param: string | null): Section | null {
  // The page before the regroup called the profile tab `userInfo`.
  if (param === 'userInfo') return 'account';
  return param !== null && Object.hasOwn(SECTIONS, param) ? param : null;
}

/**
 * The section the URL names. A hash naming a setting wins over the tab, so a
 * link written when that setting lived elsewhere (Trading permission under
 * `?tab=preferences`) still opens on it.
 */
export function readSection(params: URLSearchParams, hash: string, offered: OfferedPacks = BUILD_PACKS): Section {
  return [settingAt(hash)?.section, asSection(params.get('tab'))].find((s) => s && sectionShown(s, offered)) ?? 'account';
}

/**
 * What Settings shows, read from its address once: a section of its own, or a
 * page of the account portal (`?tab=console&page=`). `away` is a portal page
 * where its pages do not open in Settings (a phone, or a desktop app too old
 * to send the portal's ways out to the system browser), which
 * goes to the portal itself at the same page.
 */
export type SettingsView =
  | { kind: 'section'; section: Section }
  | { kind: 'portal'; page: string }
  | { kind: 'away'; page: string };

export function readSettingsView(
  params: URLSearchParams,
  hash: string,
  portalHere: boolean,
  offered: OfferedPacks = BUILD_PACKS,
): SettingsView {
  const page = readPortalPage(params);
  if (page !== null) return portalHere ? { kind: 'portal', page } : { kind: 'away', page };
  return { kind: 'section', section: readSection(params, hash, offered) };
}
