import { InvestingProfilePanel } from '@/pages/Settings/panels/InvestingProfilePanel';
import { TradingPermissionSection } from '@/pages/Settings/panels/TradingPermissionSection';
import type { SettingsPart } from '@/packs/slots/settings';
import {
  ExtendedHoursRow,
  MenubarItemsRow,
  MenubarShowRow,
  PanelTilesRow,
  PanelWatchlistRow,
} from '../settings/desktopRows';
import { FINANCE_DESKTOP_SETTINGS } from './settingsMeta';

const settings: SettingsPart = {
  panels: {
    preferences: InvestingProfilePanel,
    trading: TradingPermissionSection,
  },
  desktopRows: [
    { id: 'items', group: 'menubar', place: { after: 'icon' }, anchor: FINANCE_DESKTOP_SETTINGS.menubarItems.anchor, Row: MenubarItemsRow },
    { id: 'show', group: 'menubar', place: { after: 'logo' }, anchor: FINANCE_DESKTOP_SETTINGS.menubarShow.anchor, Row: MenubarShowRow },
    { id: 'extendedHours', group: 'menubar', place: { after: 'show' }, anchor: FINANCE_DESKTOP_SETTINGS.menubarExtendedHours.anchor, Row: ExtendedHoursRow },
    { id: 'tiles', group: 'panel', place: { after: 'sections' }, anchor: FINANCE_DESKTOP_SETTINGS.panelTiles.anchor, Row: PanelTilesRow },
    { id: 'watchlist', group: 'panel', place: { after: 'tiles' }, anchor: FINANCE_DESKTOP_SETTINGS.panelWatchlist.anchor, Row: PanelWatchlistRow },
  ],
};

export default settings;
