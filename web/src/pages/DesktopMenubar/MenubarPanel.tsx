/**
 * The panel under the menu bar icon: the sections the user chose in
 * Settings, in that order. Every row opens its page in the main window; the
 * panel itself navigates nowhere. What shows beside the icon is chosen in
 * Settings, not here.
 */
import { useTranslation } from 'react-i18next';
import { Settings } from 'lucide-react';
import { openingPathFor } from '@/lib/appRoutes';
import { useServerPacks } from '@/hooks/useServerPacks';
import { canDesktopSettings, openInMain } from '@/lib/desktop';
import { DEFAULT_MENUBAR, DEFAULT_PANEL, useDesktopSettings } from '@/lib/desktopSettings';
import { usePageVisible } from '@/hooks/usePageVisible';
import { menubarPartsFor, menubarSection } from './menubarParts';
import { PackMenubarProviders } from './PackMenubarProviders';
import type { SectionProps } from './panelContext';
import { useRefetchOnOpen } from './panelReads';

/** Where there is no shell to ask (a browser), the panel stands on the defaults. */
const DEFAULT_SETTINGS: SectionProps['settings'] = { menubar: DEFAULT_MENUBAR, panel: DEFAULT_PANEL };

export function MenubarPanel() {
  const { view, failed } = useDesktopSettings();
  // Drawn once the shell has said which sections to show, so a hidden one is never fetched.
  const settings = view ?? (failed ? DEFAULT_SETTINGS : null);
  if (!settings) return null;
  return <PanelBody settings={settings} />;
}

function PanelBody({ settings }: { settings: SectionProps['settings'] }) {
  const { t } = useTranslation();
  // Visible is open: the shell hides the window whenever the panel closes,
  // and leaves it throttled so its visibility tells.
  const active = usePageVisible();
  useRefetchOnOpen(active);
  const visible = settings.panel.sections.filter((s) => s.visible).map((s) => s.id);
  const settingsPath = canDesktopSettings() ? '/settings?tab=desktop' : '/settings';
  const offered = useServerPacks();

  return (
    <PackMenubarProviders active={active} shown={visible}>
      <div className="mb-panel">
        {visible.map((id) => {
          const Body = menubarSection(id, offered);
          return Body && <Body key={id} active={active} settings={settings} />;
        })}
        <footer className="mb-footer">
          <button type="button" className="mb-open" onClick={() => openInMain(openingPathFor(offered))}>
            {t('settings:menubar.open')}
          </button>
          {menubarPartsFor(offered).footers.map(({ pack, Footer }) => (
            <Footer key={pack} active={active} />
          ))}
          <button
            type="button"
            className="mb-icon-btn"
            onClick={() => openInMain(settingsPath)}
            aria-label={t('settings:menubar.settings')}
            title={t('settings:menubar.settings')}
          >
            <Settings size={14} />
          </button>
        </footer>
      </div>
    </PackMenubarProviders>
  );
}
