/**
 * The desktop shell's settings as the web reads and edits them: the limits
 * the shell clamps to, the defaults, one identity per menu bar item, and the
 * hook both the Settings section and the menu bar panel draw from.
 */
import { useEffect, useState } from 'react';
import desktopSettingsParts from 'virtual:packs/desktopSettings';
import {
  getDesktopSettings,
  onDesktopSettings,
  setDesktopSettings,
  type DesktopSettings,
  type DesktopSettingsPatch,
  type DesktopSettingsView,
  type MenubarItem,
  type PanelSectionId,
} from '@/lib/desktop';
import { KeyOwners } from '@/packs/merge';
import { BASE_OWNER } from '@/packs/types';
import { BUILD_PACKS, ownerOffered, type OfferedPacks } from '@/packs/offered';

export type MenubarSettings = DesktopSettings['menubar'];
export type PanelSettings = DesktopSettings['panel'];

/** The shell clamps to 2..30; offered as choices so a pick is never clamped behind the user's back. */
export const ROTATE_SECONDS = [2, 3, 4, 5, 6, 8, 10, 15, 20, 30] as const;

/** Every section the shell keeps, in its default order. */
export const SECTION_IDS: readonly PanelSectionId[] = ['market', 'portfolio', 'watchlist', 'agent'];

/** Base's values show nothing beside the icon and no tiles; a pack's defaults fill them. */
const BASE_MENUBAR: MenubarSettings = {
  enabled: true,
  items: [],
  style: 'rotate',
  rotateSeconds: 4,
  show: 'change',
  extendedHours: true,
  logo: true,
};

const BASE_PANEL: PanelSettings = {
  sections: SECTION_IDS.map((id) => ({ id, visible: true })),
  tiles: [],
  watchlistId: null,
  watchlistRows: 5,
};

/** Base's defaults with each pack's over them; two packs setting one field clash. */
function withPackDefaults<T extends object>(group: 'menubar' | 'panel', base: T): T {
  const owners = new KeyOwners(`desktop ${group} defaults`);
  const merged = { ...base } as Record<string, unknown>;
  for (const { pack, part } of desktopSettingsParts) {
    for (const [key, value] of Object.entries(part.defaults?.[group] ?? {})) {
      owners.claim(key, pack);
      merged[key] = value;
    }
  }
  return merged as T;
}

export const DEFAULT_MENUBAR: MenubarSettings = withPackDefaults('menubar', BASE_MENUBAR);
export const DEFAULT_PANEL: PanelSettings = withPackDefaults('panel', BASE_PANEL);

const SECTION_LABELS: Readonly<Record<string, { labelKey: string; pack?: string }>> = (() => {
  const owners = new KeyOwners('desktop panel sections');
  const labels: Record<string, { labelKey: string; pack?: string }> = { agent: { labelKey: 'settings:desktop.section.agent' } };
  owners.claim('agent', BASE_OWNER);
  for (const { pack, part } of desktopSettingsParts) {
    for (const [id, { labelKey }] of Object.entries(part.sections ?? {})) {
      owners.claim(id, pack);
      labels[id] = { labelKey, pack };
    }
  }
  return labels;
})();

/**
 * The label key Settings names a panel section by, or null for one nothing
 * draws, which is also a pack's section where the server does not run it.
 */
export function sectionLabelKey(id: string, offered: OfferedPacks = BUILD_PACKS): string | null {
  const label = Object.hasOwn(SECTION_LABELS, id) ? SECTION_LABELS[id] : null;
  return label && ownerOffered(label.pack, offered) ? label.labelKey : null;
}

/** One key per thing, so a list holds each once and a drag can name what it moved. */
export function itemKey(item: MenubarItem): string {
  return 'symbol' in item ? `${item.kind}:${item.symbol.toUpperCase()}` : 'portfolio';
}

export function hasItem(items: readonly MenubarItem[], item: MenubarItem): boolean {
  const key = itemKey(item);
  return items.some((it) => itemKey(it) === key);
}

/** The list with `item` at its end, or the same list when it already holds it or is full. */
export function withItem<T extends MenubarItem>(items: readonly T[], item: T, max: number): T[] {
  if (items.length >= max || hasItem(items, item)) return [...items];
  return [...items, item];
}

/** The given choices, plus the current value where the shell holds one they leave out. */
export function choicesWith(choices: readonly number[], current: number): number[] {
  return choices.includes(current) ? [...choices] : [...choices, current].sort((a, b) => a - b);
}

/** The shell repairs every field it stores; this only fills a group it left out. */
export function normalize(view: DesktopSettingsView): DesktopSettingsView {
  return {
    ...view,
    menubar: { ...DEFAULT_MENUBAR, ...view.menubar },
    panel: { ...DEFAULT_PANEL, ...view.panel },
  };
}

/** Applies a one-level patch the way the shell does. Arrays replace whole. */
function applyPatch(view: DesktopSettingsView, patch: DesktopSettingsPatch): DesktopSettingsView {
  const next = { ...view } as DesktopSettingsView & Record<string, unknown>;
  for (const [key, value] of Object.entries(patch)) {
    const current = next[key];
    next[key] =
      value && typeof value === 'object' && !Array.isArray(value) && current && typeof current === 'object'
        ? { ...(current as object), ...(value as object) }
        : value;
  }
  return next;
}

export interface DesktopSettingsState {
  /** Null until the shell answers, and where it cannot. */
  view: DesktopSettingsView | null;
  /** The shell gave no answer: a browser, or a shell without settings. */
  failed: boolean;
  /** Moves the view at once, then takes the shell's answer as the truth, or
   *  reads it again when the save got none. */
  save: (patch: DesktopSettingsPatch) => void;
}

/**
 * The shell's settings, followed as they change anywhere (Settings, the
 * icon's menu, a pin in the panel), so every surface draws the view the
 * shell sent last.
 */
export function useDesktopSettings(): DesktopSettingsState {
  const [view, setView] = useState<DesktopSettingsView | null>(null);
  const [failed, setFailed] = useState(false);

  useEffect(() => {
    let live = true;
    void getDesktopSettings().then((answer) => {
      if (!live) return;
      if (answer) setView(normalize(answer));
      else setFailed(true);
    });
    const off = onDesktopSettings((answer) => {
      if (live) setView(normalize(answer));
    });
    return () => {
      live = false;
      off();
    };
  }, []);

  const save = (patch: DesktopSettingsPatch) => {
    setView((current) => (current ? applyPatch(current, patch) : current));
    void setDesktopSettings(patch).then((answer) => {
      // The shell's answer wins, including a shortcut it could not register.
      if (answer) {
        setView(normalize(answer));
        return;
      }
      // Not taken: draw what the shell holds again, not a change it never kept.
      void getDesktopSettings().then((held) => {
        if (held) setView(normalize(held));
      });
    });
  };

  return { view, failed, save };
}
