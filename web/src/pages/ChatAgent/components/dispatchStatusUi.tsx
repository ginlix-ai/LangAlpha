/**
 * How a run handed to a workspace analyst reads in the composer's report-back
 * list: the run's own status, which the roster follows. The transcript speaks
 * the hand-off's phase instead (`analystHandoff/handoffModel.ts`); both draw
 * from the run-row kit's glyphs.
 */
import { useTranslation } from 'react-i18next';
import { AlertCircle, Check, StopCircle } from 'lucide-react';
import { Loader } from '@/components/ui/loader';
import type { AnalystDispatchStatus } from '../hooks/useAnalystDispatchStatus';
import { RunGlyph, type RunGlyphKind } from './messageList/runCard';

const DANGER = 'var(--color-icon-danger)';

type ComposerGlyphKind = RunGlyphKind | 'check';

/** Text and a small glyph, never a filled pill or accent bar: amber stays
 *  annotation-only. The composer's list is roomy enough to keep a check for
 *  a finished run, which the transcript's dense rows leave out. */
function ComposerGlyph({ kind }: { kind: ComposerGlyphKind }) {
  return kind === 'check'
    ? <Check aria-hidden className="h-3 w-3 shrink-0 stroke-[2.5] text-(--color-success)" />
    : <RunGlyph kind={kind} />;
}

/** A run's own status, as the composer's report-back list shows it. */
const STATUS_LOOK: Record<AnalystDispatchStatus, { labelKey: string; glyph: ComposerGlyphKind; labelColor: string }> = {
  starting: { labelKey: 'chatView:chat.analystCard.statusStarting', glyph: 'live', labelColor: 'var(--color-text-tertiary)' },
  running: { labelKey: 'chatView:chat.analystCard.statusWorking', glyph: 'live', labelColor: 'var(--color-text-tertiary)' },
  needs_input: { labelKey: 'chatView:chat.analystCard.statusNeedsInput', glyph: 'ring', labelColor: 'var(--color-accent-primary)' },
  completed: { labelKey: 'chatView:chat.analystCard.statusCompleted', glyph: 'check', labelColor: 'var(--color-text-tertiary)' },
  failed: { labelKey: 'chatView:chat.analystCard.statusFailed', glyph: 'alert', labelColor: DANGER },
  stopped: { labelKey: 'chatView:chat.analystCard.statusStopped', glyph: 'stop', labelColor: 'var(--color-text-tertiary)' },
};

/** A dispatched run's glyph alone, beside a label that names the run. The
 *  glyph is decorative, so its status word stays for a screen reader. */
export function DispatchStatusGlyph({ status }: { status: AnalystDispatchStatus }) {
  const { t } = useTranslation();
  const ui = STATUS_LOOK[status];
  return (
    <>
      <ComposerGlyph kind={ui.glyph} />
      <span className="sr-only">{t(ui.labelKey)}</span>
    </>
  );
}

/** A badge glyph at the badge's size: the composer's glyphs, a size down and
 *  heavier, so each still reads on a 14px disc. */
function BadgeGlyph({ kind }: { kind: ComposerGlyphKind }) {
  switch (kind) {
    case 'live':
      // The braille glyph's dots sit small in its em box, so it takes the
      // disc's whole height to read as the rows' own liveness glyph.
      return <Loader size={14} className="leading-none text-(--color-accent-primary)" />;
    case 'check':
      return <Check className="h-2.5 w-2.5 stroke-[3.5] text-(--color-success)" />;
    case 'alert':
      return <AlertCircle strokeWidth={3} className="h-2.5 w-2.5 text-(--color-icon-danger)" />;
    case 'stop':
      return <StopCircle strokeWidth={3} className="h-2.5 w-2.5 text-(--color-text-tertiary)" />;
    default:
      return <span className="block h-2 w-2 rounded-full border-[1.5px] border-(--color-accent-primary)" />;
  }
}

/**
 * A dispatched run's status as a badge on its row's icon, for a list whose
 * second line has no room to spare. The disc takes the page's color, which
 * both lists sit on, so it cuts out of the icon rather than sitting on it.
 * Decorative: the row says the status to a screen reader itself.
 */
export function DispatchStatusBadge({ status }: { status: AnalystDispatchStatus }) {
  return (
    <span
      aria-hidden
      data-testid="dispatch-status-badge"
      data-status={status}
      className="pointer-events-none absolute -right-1 -bottom-1 flex h-3.5 w-3.5 items-center justify-center rounded-full"
      style={{ background: 'var(--color-bg-page)' }}
    >
      <BadgeGlyph kind={STATUS_LOOK[status].glyph} />
    </span>
  );
}

/** A dispatched run's status word, for a screen reader, in one live region
 *  that persists across states so each change is announced. */
export function DispatchStatusWords({ status }: { status: AnalystDispatchStatus }) {
  const { t } = useTranslation();
  return <span role="status" aria-live="polite" className="sr-only">{t(STATUS_LOOK[status].labelKey)}</span>;
}
