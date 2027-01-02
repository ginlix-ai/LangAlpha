import React, { useId, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { ShieldCheck } from 'lucide-react';
import { Popover, PopoverContent, PopoverTrigger } from '@/components/ui/popover';
import { ToggleSwitch } from '@/components/ui/switch';
import { accessItems, itemCovers, itemOn, type AccessItem } from '@/lib/appBridge/accessItems';
import { usePageSpend, useToolVerdicts } from '@/lib/appBridge/pageTools';
import { PaidLimitSelect } from '@/lib/appBridge/PaidLimitSelect';
import { DEFAULT_PAID_LIMIT, paidLimit, paidLimitGrant, type Scope } from '@/lib/appBridge/protocol';
import { useLocale } from '@/hooks/useLocale';
import { useAppScopes } from '@/lib/appBridge/useAppScopes';

interface DashboardAccessProps {
  /** What the dashboard's grants are kept under. */
  grantKey: string;
  /** The workspace it is in, whose connectors it may read. */
  workspaceId: string | null;
  /** Every scope the dashboard on screen asked to read. */
  asked: Scope[];
  /** A grant was taken back, and saved. */
  onRevoked: () => void;
  /** Closed after one was, or after a higher daily limit: the frame holds what it
   *  already read, or the refusal it was given, until it loads again. */
  onDone: () => void;
}

/**
 * What the dashboard may read of the user's own (their holdings, their
 * threads, a connector), and the way to change it after the consent bar is gone. Shown
 * only for a dashboard that asked for some: the market's data needs no leave.
 */
export function DashboardAccess({ grantKey, workspaceId, asked, onRevoked, onDone }: DashboardAccessProps): React.ReactElement | null {
  const { t } = useTranslation();
  const id = useId();
  const { granted, grant, revoke } = useAppScopes(grantKey);
  // A switch shows where it is going while its save is under way: the save
  // reads the row first, and a switch that sat still would be pressed twice.
  const [saving, setSaving] = useState<Partial<Record<string, boolean>>>({});
  const [opened, setOpened] = useState(false);
  // What a reload waits for, read as a save lands rather than as it began.
  const frame = useRef({ open: false, saves: 0, stale: false });
  const locale = useLocale();
  const limit = paidLimit(granted);
  const items = accessItems(asked, useToolVerdicts(workspaceId, asked));
  const spent = usePageSpend(workspaceId, grantKey, opened && items.some((item) => item.kind === 'paid'));
  if (!items.length) return null;
  const nameOf = (item: AccessItem) =>
    item.kind === 'scope'
      ? t(`customDashboard:access.scope.${item.scope}`)
      : item.kind === 'connector'
        ? t('customDashboard:access.connector', { name: item.label })
        : item.kind === 'paid'
          ? t('customDashboard:access.paid', { names: item.labels.join(t('appBridge.and')) })
          : t('customDashboard:access.tool', { name: item.label, tool: item.tool });

  // The frame loads again once, however many were taken back, when the last is
  // saved, and not under the pointer: its header would lose this popover on
  // the way.
  const settle = () => {
    const now = frame.current;
    if (now.open || now.saves || !now.stale) return;
    now.stale = false;
    onDone();
  };
  /** A save, and whether the frame is to load again for it. */
  const save = async (change: () => Promise<boolean>, reloads: boolean): Promise<boolean> => {
    frame.current.saves++;
    const saved = await change();
    frame.current.saves--;
    if (saved && reloads) frame.current.stale = true;
    return saved;
  };

  const toggle = async (item: AccessItem) => {
    if (item.id in saving) return;
    const on = !itemOn(item, granted);
    setSaving((held) => ({ ...held, [item.id]: on }));
    const saved = await save(() => (on ? grant(item.kind === 'paid' ? [...item.grants, paidLimitGrant(limit ?? DEFAULT_PAID_LIMIT)] : item.grants) : revoke((g) => itemCovers(item, g))), !on);
    setSaving((held) => Object.fromEntries(Object.entries(held).filter(([id]) => id !== item.id)));
    if (saved && !on) onRevoked();
    settle();
  };

  const setLimit = async (credits: number) => {
    // While another save is under way, the limit shown may be one that fails.
    const raised = credits > (limit ?? 0) || frame.current.saves > 0;
    await save(() => grant([paidLimitGrant(credits)]), raised);
    settle();
  };

  const onOpenChange = (open: boolean) => {
    frame.current.open = open;
    setOpened(open);
    settle();
  };

  return (
    <Popover onOpenChange={onOpenChange}>
      <PopoverTrigger asChild>
        <button
          type="button"
          className="tap-target flex h-9 w-9 shrink-0 items-center justify-center rounded-md transition-colors hover:bg-(--color-bg-hover)"
          style={{ color: 'var(--color-text-secondary)' }}
          title={t('customDashboard:access.label')}
          aria-label={t('customDashboard:access.label')}
        >
          <ShieldCheck size={16} />
        </button>
      </PopoverTrigger>
      <PopoverContent align="end" className="w-72 p-3">
        <p className="text-sm font-medium text-(--color-text-primary)">{t('customDashboard:access.title')}</p>
        <p className="mt-0.5 text-xs text-(--color-text-secondary)">{t('customDashboard:access.hint')}</p>
        <ul className="mt-3 flex flex-col gap-2.5">
          {items.map((item) => (
            <li key={item.id}>
              <div className="flex items-center justify-between gap-3">
                <label htmlFor={`${id}-${item.id}`} className="min-w-0 text-sm wrap-anywhere text-(--color-text-primary)">
                  {nameOf(item)}
                </label>
                <ToggleSwitch
                  id={`${id}-${item.id}`}
                  checked={saving[item.id] ?? itemOn(item, granted)}
                  onChange={() => void toggle(item)}
                />
              </div>
              {item.kind === 'paid' && (
                <>
                  {itemOn(item, granted) && (
                    <div className="mt-2 flex items-center justify-between gap-3 text-xs text-(--color-text-secondary)">
                      {t('appBridge.paidLimit')}
                      <PaidLimitSelect value={limit ?? DEFAULT_PAID_LIMIT} onChange={(credits) => void setLimit(credits)} />
                    </div>
                  )}
                  {spent !== undefined && (
                    <p className="mt-1.5 text-xs text-(--color-text-secondary)">
                      {t('customDashboard:access.spent', { credits: spent.toLocaleString(locale, { maximumFractionDigits: 1 }) })}
                    </p>
                  )}
                </>
              )}
            </li>
          ))}
        </ul>
      </PopoverContent>
    </Popover>
  );
}
