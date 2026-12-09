import type { DesktopSettings, PanelSectionId } from '@/lib/desktop';

/**
 * What a pack says about the desktop shell's stored settings, from
 * `src/packs/<name>/slots/desktopSettings.ts`. Data only: the menu bar page
 * and Settings both read it, so nothing here may pull either one's code in.
 *
 * `defaults` fill the fields the web stands on where the shell gives no
 * answer (a browser) or leaves a group out; base gives every field a value
 * that shows nothing, and a pack's replaces it. `sections` names the panel
 * sections the pack draws, so Settings lists them by these labels; a section
 * no one names is kept in the stored list but not offered.
 */
export interface DesktopSettingsPart {
  defaults?: {
    menubar?: Partial<DesktopSettings['menubar']>;
    panel?: Partial<DesktopSettings['panel']>;
  };
  sections?: { readonly [K in PanelSectionId]?: { labelKey: string } };
}
