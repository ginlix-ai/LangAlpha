/**
 * The Desktop app section's market rows: what sits beside the menu bar icon
 * and how it reads, and the panel's tiles and watchlist.
 */
import { useQuery } from '@tanstack/react-query';
import { useTranslation } from 'react-i18next';
import { Select } from '@/components/ui/select';
import { desktop, type DesktopSettings } from '@/lib/desktop';
import { choicesWith } from '@/lib/desktopSettings';
import { watchlistsQuery } from '@/packs/finance/hooks/membershipQueries';
import type { DesktopRowProps } from '@/packs/slots/settings';
import { SegmentedRow, SettingRow, ToggleRow } from '@/pages/Settings/components/SettingsLayout';
import { useSettingCopy } from '@/pages/Settings/components/useSettingCopy';
import { ListRow } from '@/pages/Settings/panels/DesktopLists';
import { FINANCE_DESKTOP_SETTINGS as SETTINGS } from '../slots/settingsMeta';
import { ItemChips } from './DesktopItemChips';
import { MAX_MENUBAR_ITEMS, MAX_PANEL_TILES, WATCHLIST_ROWS } from './desktopItems';

type Menubar = DesktopSettings['menubar'];

/**
 * Where the menu bar items appear on this platform: beside the icon on a Mac,
 * in the tray icon's tooltip on Windows, at the top of the tray menu on Linux.
 */
function itemsWhereKey(trayTitle: boolean, platform: string): string {
  if (trayTitle) return 'settings:desktop.menubarItemsDesc';
  return platform === 'linux' ? 'settings:desktop.menubarItemsDescMenu' : 'settings:desktop.menubarItemsDescTooltip';
}

export function MenubarItemsRow({ settings, save }: DesktopRowProps) {
  const { t } = useTranslation();
  const copy = useSettingCopy();
  const platform = desktop?.platform ?? '';
  return (
    <ListRow
      {...copy(SETTINGS.menubarItems)}
      description={t(itemsWhereKey(settings.support.trayTitle, platform))}
    >
      {(labelledBy) => (
        <ItemChips
          items={settings.menubar.items}
          onChange={(items) => save({ menubar: { items } })}
          max={MAX_MENUBAR_ITEMS}
          allowPortfolio
          addLabel={t('settings:desktop.addSymbol')}
          labelledBy={labelledBy}
        />
      )}
    </ListRow>
  );
}

export function MenubarShowRow({ settings, save }: DesktopRowProps) {
  const { t } = useTranslation();
  const copy = useSettingCopy();
  const { menubar } = settings;
  return (
    <SegmentedRow<Menubar['show']>
      {...copy(SETTINGS.menubarShow)}
      value={menubar.show}
      onChange={(show) => { if (show !== menubar.show) save({ menubar: { show } }); }}
      options={[
        { value: 'change', label: t('settings:desktop.menubarShowChange') },
        { value: 'price', label: t('settings:desktop.menubarShowPrice') },
        { value: 'both', label: t('settings:desktop.menubarShowBoth') },
      ]}
    />
  );
}

export function ExtendedHoursRow({ settings, save }: DesktopRowProps) {
  const copy = useSettingCopy();
  const { menubar } = settings;
  return (
    <ToggleRow
      {...copy(SETTINGS.menubarExtendedHours)}
      checked={menubar.extendedHours}
      onChange={() => save({ menubar: { extendedHours: !menubar.extendedHours } })}
    />
  );
}

export function PanelTilesRow({ settings, save }: DesktopRowProps) {
  const { t } = useTranslation();
  const copy = useSettingCopy();
  return (
    <ListRow {...copy(SETTINGS.panelTiles)}>
      {(labelledBy) => (
        <ItemChips
          items={settings.panel.tiles}
          onChange={(tiles) => save({ panel: { tiles } })}
          max={MAX_PANEL_TILES}
          addLabel={t('settings:desktop.addTile')}
          labelledBy={labelledBy}
        />
      )}
    </ListRow>
  );
}

/**
 * Which watchlist the panel shows, and how many of its rows. Null follows the
 * user's default list, so that list is offered once, as the default, rather
 * than a second time by its id.
 */
export function PanelWatchlistRow({ settings, save }: DesktopRowProps) {
  const { t } = useTranslation();
  const copy = useSettingCopy();
  const { data: lists = [] } = useQuery(watchlistsQuery());
  const { watchlistId, watchlistRows: rows } = settings.panel;
  const fallback = lists.find((list) => list.isDefault) ?? lists[0];
  const others = lists.filter((list) => list !== fallback);
  const value = watchlistId && others.some((list) => list.id === watchlistId) ? watchlistId : '';
  return (
    <SettingRow {...copy(SETTINGS.panelWatchlist)}>
      <div className="flex flex-wrap items-center justify-end gap-2">
        <Select
          className="w-44"
          aria-label={t('settings:desktop.watchlistWhich')}
          value={value}
          onChange={(e) => save({ panel: { watchlistId: e.target.value || null } })}
        >
          <option value="">
            {/* A list that is itself called "Default" reads as "Default (default)"
                when tagged, so it is shown by its name alone. */}
            {fallback?.name &&
            fallback.name.trim().toLocaleLowerCase() !==
              t('settings:desktop.watchlistDefault').toLocaleLowerCase()
              ? t('settings:desktop.watchlistDefaultNamed', { name: fallback.name })
              : t('settings:desktop.watchlistDefault')}
          </option>
          {others.map((list) => (
            <option key={list.id} value={list.id}>{list.name}</option>
          ))}
        </Select>
        <Select
          className="w-28"
          aria-label={t('settings:desktop.watchlistRowsLabel')}
          value={String(rows)}
          onChange={(e) => save({ panel: { watchlistRows: Number(e.target.value) } })}
        >
          {choicesWith(WATCHLIST_ROWS, rows).map((n) => (
            <option key={n} value={n}>{t('settings:desktop.watchlistRows', { count: n })}</option>
          ))}
        </Select>
      </div>
    </SettingRow>
  );
}
