import { CandlestickChart, PieChart } from 'lucide-react';
import { TRADING_PERMISSION_ANCHOR } from '@/lib/tradingPermission';
import type { PackSetting, SettingsMetaPart } from '@/packs/slots/settings';

/** The rows the investing profile and trading permission panels draw, with the words the search finds them by. */
export const FINANCE_SETTINGS = {
  investingAnswers: {
    section: 'preferences', anchor: 'investing-profile', labelKey: 'settings:investingAnswers', descKey: 'settings:preferencesDesc',
    place: { after: 'logout' },
  },
  resetPreferences: {
    section: 'preferences', anchor: 'reset-preferences', labelKey: 'settings:resetPreferences', descKey: 'settings:resetPreferencesDesc',
    place: { after: 'investingAnswers' },
  },
  tradingPermission: {
    section: 'trading', anchor: TRADING_PERMISSION_ANCHOR, labelKey: 'settings:tradingPermission.title', descKey: 'settings:tradingPermission.desc',
    place: { after: 'connectedApps' },
  },
  orderRationale: {
    section: 'trading', anchor: 'order-rationale', labelKey: 'settings:orderRationale.title', descKey: 'settings:orderRationale.desc',
    place: { after: 'tradingPermission' },
  },
} satisfies Record<string, PackSetting>;

/** The Desktop app section's market rows, drawn while the menu bar icon is on, which it is by default. */
export const FINANCE_DESKTOP_SETTINGS = {
  // Rotate / side by side and the logo switch are drawn only where the text
  // sits beside the icon (macOS), so they are found through the list they lay out.
  menubarItems: {
    section: 'desktop', anchor: 'menubar-items', labelKey: 'settings:desktop.menubarItems', descKey: 'settings:desktop.menubarItemsDesc',
    alsoKeys: ['settings:desktop.menubarStyle', 'settings:desktop.menubarStyleRotate', 'settings:desktop.menubarStyleSide', 'settings:desktop.menubarLogo', 'settings:desktop.addSymbol'],
    place: { after: 'menubarIcon' },
  },
  menubarShow: {
    section: 'desktop', anchor: 'menubar-show', labelKey: 'settings:desktop.menubarShow', descKey: 'settings:desktop.menubarShowDesc',
    alsoKeys: ['settings:desktop.menubarGroup'], place: { after: 'menubarItems' },
  },
  menubarExtendedHours: {
    section: 'desktop', anchor: 'menubar-extended-hours', labelKey: 'settings:desktop.menubarExtended', descKey: 'settings:desktop.menubarExtendedDesc',
    alsoKeys: ['settings:desktop.menubarGroup'], place: { after: 'menubarShow' },
  },
  panelTiles: {
    section: 'desktop', anchor: 'panel-tiles', labelKey: 'settings:desktop.panelTiles', descKey: 'settings:desktop.panelTilesDesc',
    alsoKeys: ['settings:desktop.panelGroup'], place: { after: 'panelSections' },
  },
  panelWatchlist: {
    section: 'desktop', anchor: 'panel-watchlist', labelKey: 'settings:desktop.panelWatchlist', descKey: 'settings:desktop.panelWatchlistDesc',
    alsoKeys: ['settings:desktop.panelGroup'], place: { after: 'panelTiles' },
  },
} satisfies Record<string, PackSetting>;

const settingsMeta: SettingsMetaPart = {
  sections: {
    // Keyed `preferences`, as links to the investing profile always have been.
    preferences: {
      labelKey: 'settings:section.preferences', descKey: 'settings:definition.preferences', icon: PieChart,
      group: 'account', place: { after: 'account' }, portalAnchor: true,
    },
    trading: {
      labelKey: 'settings:section.trading', descKey: 'settings:definition.trading', icon: CandlestickChart,
      group: 'agent', place: 'end',
    },
  },
  settings: { ...FINANCE_SETTINGS, ...FINANCE_DESKTOP_SETTINGS },
};

export default settingsMeta;
