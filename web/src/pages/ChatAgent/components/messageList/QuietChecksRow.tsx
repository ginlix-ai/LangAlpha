import { useState, type ReactElement } from 'react';
import { useTranslation } from 'react-i18next';
import { AlarmClock, ChevronRight } from 'lucide-react';
import { motion } from '@/lib/framer';
import { SPRING_FOLD } from '@/lib/motion';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { useLoadedHomeTimezone } from '@/hooks/useHomeTimezone';
import { announceAnchoredToggle } from '../../utils/anchoredToggle';
import { PlanStopRow } from '@/components/ui/error-banner';
import { FoldPanel } from './FoldPanel';
import type { QuietCheck } from './quietChecks';
import { quietEntryText, quietHeaderText } from './wakeupRowLabels';

const RULE = { borderTop: '1px solid var(--color-border-muted)' };

/** A stopped run's card goes once its limit resets: the divider alone then
 *  says what happened. */
const nothing = () => null;

/**
 * Wake turns with nothing to read, drawn as one divider: a check that found
 * nothing, or that a plan's limit stopped, has nothing to read, so its turn
 * is not shown. Opening it lists one line per check, with what the agent said
 * it checked. A stopped run keeps its newest stop's card under the divider
 * while the limit holds.
 */
export function QuietChecksRow({ checks }: { checks: readonly QuietCheck[] }): ReactElement {
  const { t } = useTranslation();
  const locale = useLocale();
  const zone = useLoadedHomeTimezone();
  // Only which day is today moves the labels.
  const now = useNow(60 * 60_000);
  const [open, setOpen] = useState(false);
  const { end } = checks[checks.length - 1];
  return (
    <div className="my-1" data-quiet-checks={checks.length} data-check-end={end.kind}>
      <div className="flex items-center gap-3 py-2">
        <div className="min-w-4 flex-1" style={RULE} />
        <button
          type="button"
          aria-expanded={open}
          onClick={(e) => { announceAnchoredToggle(e.currentTarget); setOpen((v) => !v); }}
          className="inline-flex min-w-0 items-center gap-1.5 bg-transparent border-0 p-0 text-xs tabular-nums cursor-pointer transition-colors hover:text-foreground"
          style={{ color: 'var(--color-text-tertiary)' }}
        >
          <AlarmClock aria-hidden="true" className="h-3.5 w-3.5 shrink-0" />
          <span>{quietHeaderText(checks, t, locale, now)}</span>
          {/* Right while folded, down while open, as every transcript fold turns. */}
          <motion.span
            aria-hidden="true"
            animate={{ rotate: open ? 90 : 0 }}
            transition={SPRING_FOLD}
            className="inline-flex shrink-0"
          >
            <ChevronRight className="h-3.5 w-3.5" />
          </motion.span>
        </button>
        <div className="min-w-4 flex-1" style={RULE} />
      </div>
      <FoldPanel open={open}>
        <ul
          className="mx-auto mb-2 max-w-3xl space-y-1 px-3 text-xs tabular-nums"
          style={{ color: 'var(--color-text-tertiary)' }}
        >
          {checks.map((check) => (
            <li key={check.turnIndex} className="wrap-break-word">{quietEntryText(check, t, locale, now, zone)}</li>
          ))}
        </ul>
      </FoldPanel>
      {end.kind === 'stopped' && <PlanStopRow stop={end.stop} settled={nothing} />}
    </div>
  );
}
