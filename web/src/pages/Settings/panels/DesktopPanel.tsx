import { Fragment, useId, useState, type KeyboardEvent, type ReactNode } from 'react';
import { useLocation } from 'react-router';
import { useTranslation } from 'react-i18next';
import { Button } from '@/components/ui/button';
import { Select } from '@/components/ui/select';
import { SegmentedControl } from '@/components/ui/segmented-control';
import { desktop, type DesktopSettings } from '@/lib/desktop';
import { ROTATE_SECONDS, choicesWith, useDesktopSettings } from '@/lib/desktopSettings';
import { SegmentedRow, SettingRow, SettingsGroup, ToggleRow } from '../components/SettingsLayout';
import { useSettingCopy } from '../components/useSettingCopy';
import { SETTINGS, settingAt } from '../sections';
import { acceleratorFromPress, formatAccelerator } from './desktopShortcut';
import { ListRow, SectionList } from './DesktopLists';
import { useServerPacks } from '@/hooks/useServerPacks';
import { PACK_ROW_ANCHORS, desktopRowsFor, type DesktopRow } from './desktopRows';

type NotificationKind = keyof DesktopSettings['notifications'];
type Menubar = DesktopSettings['menubar'];
type Badge = DesktopSettings['badge'];

const BADGE_LABEL: Record<Badge, string> = {
  count: 'settings:desktop.badgeCount',
  dot: 'settings:desktop.badgeDot',
  off: 'settings:desktop.badgeOff',
};

/** The rows drawn only while the menu bar icon is on. */
const UNDER_ICON: ReadonlySet<string> = new Set([SETTINGS.panelSections.anchor, ...PACK_ROW_ANCHORS]);

/**
 * Desktop app: what the shell keeps for this computer (notifications, the
 * menu bar and its panel, how the app starts, how it updates). Read from the shell and
 * written back to it; the account holds none of it, so each computer is set
 * on its own. The shell also changes it from elsewhere (a switch in the
 * icon's menu), so the section draws whatever view the shell sent last. Rows a platform cannot do are left out rather than drawn off.
 */
export function DesktopPanel() {
  const { t } = useTranslation();
  const copy = useSettingCopy();
  const { view: settings, failed, save } = useDesktopSettings();
  const { hash } = useLocation();
  const rows = desktopRowsFor(useServerPacks());

  if (!settings) {
    return failed ? (
      <SettingsGroup>
        <SettingRow label={t('settings:desktop.unavailable')} />
      </SettingsGroup>
    ) : null;
  }

  const saveMenubar = (patch: Partial<Menubar>) => save({ menubar: patch });

  const toggleNotification = (kind: NotificationKind) =>
    save({ notifications: { [kind]: !settings.notifications[kind] } });

  const notificationRows: { kind: NotificationKind; setting: (typeof SETTINGS)[keyof typeof SETTINGS] }[] = [
    { kind: 'turn', setting: SETTINGS.notifyTurn },
    { kind: 'needs_input', setting: SETTINGS.notifyNeedsInput },
    { kind: 'wakeup', setting: SETTINGS.notifyWakeup },
    { kind: 'automation', setting: SETTINGS.notifyAutomation },
    { kind: 'started', setting: SETTINGS.notifyStarted },
  ];

  const { support, menubar, panel } = settings;
  const menubarOn = menubar.enabled;
  const platform = desktop?.platform ?? '';
  // A search for a row the icon hides opens on the icon's switch, which
  // brings it back, rather than on nothing.
  const sought = settingAt(hash)?.anchor;
  const iconAnchor = !menubarOn && sought && UNDER_ICON.has(sought) ? sought : SETTINGS.menubarIcon.anchor;

  const menubarRow = (id: string): ReactNode => {
    switch (id) {
      case 'icon':
        return (
          <ToggleRow
            {...copy(SETTINGS.menubarIcon)}
            id={iconAnchor}
            checked={menubarOn}
            onChange={() => saveMenubar({ enabled: !menubarOn })}
          />
        );
      case 'style':
        return menubarOn && support.trayTitle && (
          <StyleRow
            style={menubar.style}
            rotateSeconds={menubar.rotateSeconds}
            onStyle={(style) => { if (style !== menubar.style) saveMenubar({ style }); }}
            onRotateSeconds={(rotateSeconds) => saveMenubar({ rotateSeconds })}
          />
        );
      case 'logo':
        return menubarOn && support.trayLogo && (
          <ToggleRow
            label={t('settings:desktop.menubarLogo')}
            description={t('settings:desktop.menubarLogoDesc')}
            checked={menubar.logo}
            onChange={() => saveMenubar({ logo: !menubar.logo })}
          />
        );
      case 'shortcut':
        return menubarOn && support.shortcut && (
          <ShortcutRow
            shortcut={settings.shortcut}
            error={settings.shortcutError}
            onSave={(shortcut) => save({ shortcut })}
          />
        );
      default:
        return null;
    }
  };

  const panelRow = (id: string): ReactNode =>
    id === 'sections' ? (
      <ListRow {...copy(SETTINGS.panelSections)}>
        {(labelledBy) => (
          <SectionList
            sections={panel.sections}
            onChange={(sections) => save({ panel: { sections } })}
            labelledBy={labelledBy}
          />
        )}
      </ListRow>
    ) : null;

  // A pack's row is under the icon, as every row of these groups but the icon's own is.
  const drawRows = (rows: readonly DesktopRow[], baseRow: (id: string) => ReactNode) =>
    rows.map(({ id, Row }) => (
      <Fragment key={id}>{Row ? menubarOn && <Row settings={settings} save={save} /> : baseRow(id)}</Fragment>
    ));

  return (
    <>
      <SettingsGroup title={t('settings:desktop.notificationsGroup')} description={t('settings:desktop.notificationsGroupDesc')}>
        {notificationRows.map(({ kind, setting }) => (
          <ToggleRow
            key={kind}
            {...copy(setting)}
            checked={settings.notifications[kind]}
            onChange={() => toggleNotification(kind)}
          />
        ))}
        {support.badge && (
          <SegmentedRow<Badge>
            label={t('settings:desktop.badge')}
            description={t('settings:desktop.badgeDesc')}
            value={settings.badge}
            onChange={(badge) => { if (badge !== settings.badge) save({ badge }); }}
            options={support.badge.map((value) => ({ value, label: t(BADGE_LABEL[value]) }))}
          />
        )}
      </SettingsGroup>

      <SettingsGroup title={t('settings:desktop.menubarGroup')}>{drawRows(rows.menubar, menubarRow)}</SettingsGroup>

      {menubarOn && (
        <SettingsGroup title={t('settings:desktop.panelGroup')} description={t('settings:desktop.panelGroupDesc')}>
          {drawRows(rows.panel, panelRow)}
        </SettingsGroup>
      )}

      {(support.openAtLogin || support.keepRunningInTray) && (
        <SettingsGroup title={t('settings:desktop.startupGroup')}>
          {support.openAtLogin && (
            <ToggleRow
              label={t('settings:desktop.openAtLogin')}
              // With no Dock and no icon, a login launch opens the window
              // (desktop/AGENTS.md): a background start would be unfindable.
              description={t(platform !== 'darwin' && !menubarOn ? 'settings:desktop.openAtLoginWindowDesc' : 'settings:desktop.openAtLoginDesc')}
              checked={settings.openAtLogin}
              onChange={() => save({ openAtLogin: !settings.openAtLogin })}
            />
          )}
          {support.keepRunningInTray && (
            <ToggleRow
              label={t('settings:desktop.keepRunning')}
              description={t('settings:desktop.keepRunningDesc')}
              checked={settings.keepRunningInTray}
              onChange={() => save({ keepRunningInTray: !settings.keepRunningInTray })}
            />
          )}
        </SettingsGroup>
      )}

      {support.automaticUpdates && (
        <SettingsGroup title={t('settings:desktop.updatesGroup')}>
          <ToggleRow
            label={t('settings:desktop.automaticUpdates')}
            description={t('settings:desktop.automaticUpdatesDesc')}
            checked={settings.automaticUpdates ?? true}
            onChange={() => save({ automaticUpdates: !(settings.automaticUpdates ?? true) })}
          />
        </SettingsGroup>
      )}
    </>
  );
}

/** With more than one item beside the icon: one slot cycling (and how often), or side by side. */
function StyleRow({ style, rotateSeconds, onStyle, onRotateSeconds }: {
  style: Menubar['style'];
  rotateSeconds: number;
  onStyle: (style: Menubar['style']) => void;
  onRotateSeconds: (seconds: number) => void;
}) {
  const { t } = useTranslation();
  const labelId = useId();
  return (
    <SettingRow
      label={t('settings:desktop.menubarStyle')}
      description={t('settings:desktop.menubarStyleDesc')}
      labelId={labelId}
    >
      <div className="flex flex-wrap items-center justify-end gap-2">
        <SegmentedControl<Menubar['style']>
          labelledBy={labelId}
          value={style}
          onChange={onStyle}
          options={[
            { value: 'rotate', label: t('settings:desktop.menubarStyleRotate') },
            { value: 'side', label: t('settings:desktop.menubarStyleSide') },
          ]}
        />
        {style === 'rotate' && (
          <Select
            className="w-28"
            aria-label={t('settings:desktop.rotateEvery')}
            value={String(rotateSeconds)}
            onChange={(e) => onRotateSeconds(Number(e.target.value))}
          >
            {choicesWith(ROTATE_SECONDS, rotateSeconds).map((s) => (
              <option key={s} value={s}>{t('settings:desktop.rotateSeconds', { count: s })}</option>
            ))}
          </Select>
        )}
      </div>
    </SettingRow>
  );
}

/**
 * The shortcut that opens the menu bar panel from anywhere. Recorded from the
 * next key press rather than typed, since an accelerator's spelling is the
 * shell's, not the user's.
 */
function ShortcutRow({
  shortcut,
  error,
  onSave,
}: {
  shortcut: string;
  error?: string;
  onSave: (shortcut: string) => void;
}) {
  const { t } = useTranslation();
  const [recording, setRecording] = useState(false);
  const platform = desktop?.platform ?? '';

  const onKeyDown = (e: KeyboardEvent<HTMLButtonElement>) => {
    if (!recording) return;
    e.preventDefault();
    e.stopPropagation();
    if (e.key === 'Escape') {
      setRecording(false);
      return;
    }
    const accelerator = acceleratorFromPress(e, platform);
    if (!accelerator) return;
    setRecording(false);
    if (accelerator !== shortcut) onSave(accelerator);
  };

  const label = recording
    ? t('settings:desktop.shortcutRecording')
    : shortcut
      ? formatAccelerator(shortcut, platform)
      : t('settings:desktop.shortcutNone');

  return (
    <SettingRow
      label={t('settings:desktop.shortcut')}
      description={
        error ? (
          <span role="alert" style={{ color: 'var(--color-icon-danger)' }}>
            {t('settings:desktop.shortcutError', { error })}
          </span>
        ) : (
          t('settings:desktop.shortcutDesc')
        )
      }
    >
      <div className="flex flex-wrap gap-2">
        <Button
          type="button"
          variant="outline"
          size="sm"
          className="h-8 min-w-24 font-mono"
          aria-pressed={recording}
          onClick={() => setRecording((r) => !r)}
          onKeyDown={onKeyDown}
          onBlur={() => setRecording(false)}
        >
          {label}
        </Button>
        {shortcut && !recording && (
          <Button
            type="button"
            variant="ghost"
            size="sm"
            className="h-8"
            style={{ color: 'var(--color-text-secondary)' }}
            onClick={() => onSave('')}
          >
            {t('settings:desktop.shortcutClear')}
          </Button>
        )}
      </div>
    </SettingRow>
  );
}
