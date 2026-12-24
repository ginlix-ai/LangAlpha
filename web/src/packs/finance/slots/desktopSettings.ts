import type { DesktopSettingsPart } from '@/packs/slots/desktopSettings';

const desktopSettings: DesktopSettingsPart = {
  defaults: {
    // The shell's own default tiles, for a panel with no shell to ask.
    panel: {
      tiles: [
        { symbol: 'GSPC', kind: 'index' },
        { symbol: 'IXIC', kind: 'index' },
        { symbol: 'DJI', kind: 'index' },
        { symbol: 'VIX', kind: 'index' },
      ],
    },
  },
  sections: {
    market: { labelKey: 'settings:desktop.section.market' },
    portfolio: { labelKey: 'settings:desktop.section.portfolio' },
    watchlist: { labelKey: 'settings:desktop.section.watchlist' },
  },
};

export default desktopSettings;
