import { useCallback, useEffect, useRef, useState, type ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { Button } from '@/components/ui/button';
import { useLocale } from '@/hooks/useLocale';
import type { WakeupListLine } from '@/packs/slots/wakeups';
import type { Wakeup } from '@/types/wakeups';
import { useCancelWakeups } from '../../hooks/useWakeups';
import { stateLabel, triggerLabel, wakeupListLine, wakeupTitle } from '../wakeupLabels';
import { useThreadReadings } from '../chatView/threadReadings';

type RowError = 'cancelFailed' | 'cancelTooLate';

/**
 * A cancel's progress per wakeup, shared by the chip's list and the Status
 * panel. A `too_late` wakeup has already reached the agent, and stays listed
 * with the reason; any other outcome is settled by the listing the answer
 * carries, so it needs no word here.
 */
function useWakeupCancel(threadId: string | null, onErrors?: (ids: readonly string[]) => void) {
  const { mutateAsync } = useCancelWakeups(threadId);
  const [busy, setBusy] = useState<ReadonlySet<string>>(() => new Set());
  const [errors, setErrors] = useState<Readonly<Record<string, RowError>>>({});

  const cancel = useCallback((which: readonly string[] | 'all', ids: readonly string[]) => {
    if (ids.length === 0) return;
    setBusy((prev) => new Set([...prev, ...ids]));
    setErrors((prev) => Object.fromEntries(Object.entries(prev).filter(([id]) => !ids.includes(id))));
    mutateAsync(which).then(
      ({ results }) => {
        const late = results.filter((r) => r.outcome === 'too_late').map((r) => r.wakeup_id);
        if (late.length > 0) {
          setErrors((prev) => ({ ...prev, ...Object.fromEntries(late.map((id) => [id, 'cancelTooLate' as const])) }));
          onErrors?.(late);
        }
      },
      () => {
        setErrors((prev) => ({ ...prev, ...Object.fromEntries(ids.map((id) => [id, 'cancelFailed' as const])) }));
        onErrors?.(ids);
      },
    ).finally(() => setBusy((prev) => new Set([...prev].filter((id) => !ids.includes(id)))));
  }, [mutateAsync, onErrors]);

  return { busy, errors, cancel };
}

interface WakeupListItemProps {
  wakeup: Wakeup;
  now: number;
  userTimezone: string | null;
  busy: boolean;
  error: RowError | undefined;
  onCancel: () => void;
}

/** One wakeup: its name, what sets it off when the agent named it, where it
 *  stands, what its kind adds, and a Cancel while the server will take one. */
function WakeupListItem({ wakeup, now, userTimezone, busy, error, onCancel }: WakeupListItemProps) {
  const { t } = useTranslation();
  const locale = useLocale();
  const readings = useThreadReadings();
  const title = wakeupTitle(wakeup, t, locale, now, userTimezone);
  const trigger = wakeup.label ? triggerLabel(wakeup, t, locale, now, userTimezone) : null;
  const line = wakeupListLine(wakeup, readings, t, locale);
  return (
    <li className="flex items-start gap-2.5 px-2 py-1.5" data-wakeup-state={wakeup.state}>
      <div className="min-w-0 flex-1">
        <div className="wrap-break-word text-sm font-medium" style={{ color: 'var(--color-text-primary)' }}>
          {title}
        </div>
        {trigger && (
          <div className="mt-0.5 wrap-break-word text-xs" style={{ color: 'var(--color-text-secondary)' }}>
            {trigger}
          </div>
        )}
        <div className="mt-0.5 text-xs tabular-nums" style={{ color: 'var(--color-text-tertiary)' }}>
          {stateLabel(wakeup, t, locale, now, userTimezone)}
        </div>
        {line && <KindLine line={line} />}
        {error && (
          <div className="mt-0.5 text-xs" style={{ color: 'var(--color-loss)' }} role="alert">
            {t(`chatView:chat.wakeups.${error}`)}
          </div>
        )}
      </div>
      {wakeup.cancellable && (
        <Button
          variant="ghost"
          size="sm"
          className="h-7 shrink-0 px-2 text-xs"
          style={{ color: 'var(--color-text-secondary)' }}
          disabled={busy}
          onClick={onCancel}
          aria-label={t('chatView:chat.wakeups.cancelLabel', { label: title })}
        >
          {busy ? t('chatView:chat.wakeups.cancelling') : t('chatView:chat.wakeups.cancel')}
        </Button>
      )}
    </li>
  );
}

/** The line a wakeup's kind adds under its state, with a bar filling toward
 *  the mark it goes off at. */
function KindLine({ line }: { line: WakeupListLine }) {
  return (
    <>
      <div className="mt-0.5 text-xs tabular-nums" style={{ color: 'var(--color-text-secondary)' }}>
        {line.text}
      </div>
      {line.progress != null && (
        <div aria-hidden="true" className="relative mt-1.5 mr-1 h-1 rounded-full" style={{ background: 'var(--color-bg-hover)' }}>
          <div
            className="absolute inset-y-0 left-0 rounded-full transition-[width] duration-enter ease-out"
            style={{ width: `${Math.round(line.progress * 100)}%`, background: 'var(--color-text-quaternary)' }}
          />
          <div className="absolute -top-0.5 right-0 h-2 w-0.5 rounded-full" style={{ background: 'var(--color-text-tertiary)' }} />
        </div>
      )}
    </>
  );
}

interface WakeupListRowsProps {
  /** The thread the wakeups are in, which a Cancel goes to. */
  threadId: string | null;
  wakeups: readonly Wakeup[];
  now: number;
  userTimezone: string | null;
  /** Offer Cancel all above this many cancellable rows. */
  cancelAllFrom?: number;
  /** Draw only this many rows, the list being folded; Cancel all still
   *  covers every wakeup, drawn or not. */
  limit?: number;
  /** A row after the wakeups and before Cancel all: the fold's toggle, so
   *  Cancel all reads as the whole list's. */
  more?: ReactNode;
  /** A cancel failed for a wakeup past `limit`, whose error the folded list
   *  would keep out of sight: the list should unfold. */
  onHiddenError?: () => void;
}

/** The rows of a list of wakeups, each with its own Cancel, then Cancel all. */
export function WakeupListRows({
  threadId, wakeups, now, userTimezone, cancelAllFrom = 2, limit, more, onHiddenError,
}: WakeupListRowsProps) {
  const { t } = useTranslation();
  // Read when a cancel settles, not when it starts: the reader may fold or
  // unfold the list while it is on its way.
  const hiddenRef = useRef<readonly string[]>([]);
  useEffect(() => {
    hiddenRef.current = limit === undefined ? [] : wakeups.slice(limit).map((w) => w.wakeup_id);
  });
  const { busy, errors, cancel } = useWakeupCancel(threadId, (ids) => {
    if (ids.some((id) => hiddenRef.current.includes(id))) onHiddenError?.();
  });
  const cancellable = wakeups.filter((w) => w.cancellable).map((w) => w.wakeup_id);
  return (
    <>
      {wakeups.slice(0, limit).map((wakeup) => (
        <WakeupListItem
          key={wakeup.wakeup_id}
          wakeup={wakeup}
          now={now}
          userTimezone={userTimezone}
          busy={busy.has(wakeup.wakeup_id)}
          error={errors[wakeup.wakeup_id]}
          onCancel={() => cancel([wakeup.wakeup_id], [wakeup.wakeup_id])}
        />
      ))}
      {more}
      {cancellable.length >= cancelAllFrom && (
        <li className="flex justify-end px-2 pt-1 pb-0.5">
          <Button
            variant="ghost"
            size="sm"
            className="h-7 px-2 text-xs"
            style={{ color: 'var(--color-text-secondary)' }}
            disabled={cancellable.every((id) => busy.has(id))}
            onClick={() => cancel('all', cancellable)}
          >
            {t('chatView:chat.wakeups.cancelAll')}
          </Button>
        </li>
      )}
    </>
  );
}
