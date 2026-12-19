import type { ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { compactNumber, percent } from '@/lib/format';
import { cn } from '@/lib/utils';
import { useLocale } from '@/hooks/useLocale';
import { useContextBreakdown } from '@/pages/ChatAgent/hooks/useContextBreakdown';
import { hitRate, type TokenUsage } from '@/pages/ChatAgent/session/tokenUsage';
import type { DueSummary } from '@/pages/ChatAgent/hooks/useNextSummaryHint';
import { SwapCell } from './crossfade';
import { Tooltip, TooltipContent, TooltipProvider, TooltipTrigger } from './tooltip';
import { SkeletonBar } from './skeleton';
import { CONTEXT_PARTS, barSegments, contextRows, share, type ContextPart } from './context-panel.model';

/**
 * A hue per category (`--color-context-*`), so a legend row finds its stretch
 * of the bar. They name a part and never a state: how full the window is
 * stays the ring's to say.
 */
const PART_FILL: Record<ContextPart, string> = {
  system: 'bg-(--color-context-system)',
  tools: 'bg-(--color-context-tools)',
  mcp: 'bg-(--color-context-mcp)',
  skills: 'bg-(--color-context-skills)',
  memory: 'bg-(--color-context-memory)',
  environment: 'bg-(--color-context-environment)',
  conversation: 'bg-(--color-context-conversation)',
};

/** The fill of a window drawn without a breakdown. */
const USED_FILL = 'bg-(--color-text-primary)/60';

/** Placeholder label widths, uneven so the rows read as words to come. */
const PLACEHOLDER_WIDTHS = ['w-20', 'w-10', 'w-16', 'w-12', 'w-14', 'w-20', 'w-24'] as const;

/** One legend row's box, shared by the real rows and their placeholders so
 *  the counts land exactly where the placeholders sat. */
const LEGEND_ROW = 'flex h-4 items-center gap-2';

interface ContextPanelProps {
  /** Null while the window has not been counted: the panel is then the
   *  summary note alone, which is why the ring showed. */
  tokenUsage: TokenUsage | null;
  /** The thread whose parts are counted; with none the panel is the window
   *  alone. */
  threadId: string | null | undefined;
  /** The summary the next send writes first, said at the top while one is due. */
  summary?: DueSummary | null;
}

/**
 * The ring's popover body. It mounts only while the popover is open, so its
 * count is asked for on open and never for a panel nobody is looking at.
 */
export function ContextPanel({ tokenUsage, threadId, summary = null }: ContextPanelProps) {
  const { t } = useTranslation();
  const note = summary ? <SummaryNote summary={summary} /> : null;
  if (!tokenUsage) {
    return (
      <>
        <span className="text-sm font-medium">{t('chatView:chat.contextPanel.title')}</span>
        {note}
      </>
    );
  }
  return <CountedPanel tokenUsage={tokenUsage} threadId={threadId} note={note} />;
}

const SUMMARY_ACTION = cn(
  'tap-target flex-none rounded-md px-1.5 py-0.5 font-medium whitespace-nowrap text-(--color-text-secondary) outline-hidden transition-colors',
  'underline decoration-(--color-border-elevated) underline-offset-4 hover:text-(--color-text-primary) hover:decoration-current',
  'focus-visible:ring-2 focus-visible:ring-ring',
);

/* The next send summarizes the earlier conversation first. That is the plan,
   so the sentence leads and the way out is a quiet action beside it. After a
   break (`cold`) the user may skip it for that send, and the note then says
   what that costs, with the way back; at the threshold, or for a rebuild, the
   summary has to run, so the note only says so. Its dot is the ring's. */
function SummaryNote({ summary }: { summary: DueSummary }) {
  const { t } = useTranslation();
  return (
    <div data-summary-note className="mt-2.5 flex items-start gap-2 rounded-lg bg-(--color-warning-soft) px-2.5 py-2">
      <span aria-hidden className="mt-[0.3125rem] h-1.5 w-1.5 flex-none rounded-full bg-(--color-warning)" />
      <p className="min-w-0 flex-1 text-pretty leading-relaxed text-(--color-text-secondary)">
        {t(summary.skipped ? 'chatView:chat.nextSummary.skipped' : 'chatView:chat.nextSummary.line')}
      </p>
      {/* One button for Skip and Undo, so focus stays on it across the
          switch; only Skip has a hint to show. */}
      {summary.reason === 'cold' && (
        <TooltipProvider delayDuration={300}>
          <Tooltip open={summary.skipped ? false : undefined}>
            <TooltipTrigger asChild>
              <button type="button" onClick={summary.toggleSkip} className={SUMMARY_ACTION}>
                {t(summary.skipped ? 'chatView:chat.nextSummary.undo' : 'chatView:chat.nextSummary.skip')}
              </button>
            </TooltipTrigger>
            <TooltipContent side="top" align="end">{t('chatView:chat.nextSummary.skipHint')}</TooltipContent>
          </Tooltip>
        </TooltipProvider>
      )}
    </div>
  );
}

function CountedPanel({ tokenUsage, threadId, note }: {
  tokenUsage: TokenUsage;
  threadId: string | null | undefined;
  note: ReactNode;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const breakdown = useContextBreakdown(threadId);
  const { lastInput, lastCached, total, threshold, contextLimit } = tokenUsage;
  // Since a compaction the window is unknown until the next call, and a
  // breakdown of it would read the conversation from that unknown total.
  const compacted = !!tokenUsage.compacted;

  const pct = share(total, threshold);
  const rows = breakdown.data?.parts && !compacted ? contextRows(breakdown.data.parts, { total, lastInput }) : [];
  const segments = barSegments(rows, threshold);
  // Idle while pending means no thread to count, which is the window alone.
  const counting = !compacted && breakdown.isPending && breakdown.fetchStatus !== 'idle';
  const stopped = !compacted && breakdown.data?.reason === 'computer_stopped';

  const lastRate = hitRate(lastCached, lastInput);

  return (
    <>
      <div className="flex items-baseline justify-between gap-3">
        <span className="text-sm font-medium">{t('chatView:chat.contextPanel.title')}</span>
        <span className="truncate text-(--color-text-tertiary)">
          {compacted
            ? t('chatView:chat.contextPanel.compacted')
            : t('chatView:chat.contextPanel.used', {
              used: compactNumber(total, locale),
              threshold: compactNumber(threshold, locale),
              percent: percent(threshold > 0 ? total / threshold : 0, locale),
            })}
        </span>
      </div>

      {note}

      <div className="mt-2.5 flex h-1.5 overflow-hidden rounded-full bg-(--color-border-muted)">
        {segments.length > 0
          ? segments.map(({ key, width }) => (
              <div key={key} className={cn('h-full flex-none', PART_FILL[key])} style={{ width: `${width * 100}%` }} />
            ))
          : <div className={cn('h-full flex-none', USED_FILL)} style={{ width: `${pct * 100}%` }} />}
      </div>

      <SwapCell as="div" swapKey={rows.length > 0 ? 'rows' : counting ? 'counting' : stopped ? 'stopped' : null}>
        {rows.length > 0 ? (
          <ul className="flex flex-col gap-1 pt-2.5">
            {rows.map(({ key, tokens }) => (
              <li key={key} className={LEGEND_ROW}>
                <span aria-hidden="true" className={cn('size-2 flex-none rounded-[2px]', PART_FILL[key])} />
                <span className="min-w-0 flex-1 truncate text-(--color-text-secondary)">{t(`chatView:chat.contextPanel.parts.${key}`)}</span>
                <span className="flex-none text-(--color-text-tertiary)">{compactNumber(tokens, locale)}</span>
              </li>
            ))}
          </ul>
        ) : counting ? (
          // As many rows as the legend can have, so the panel keeps its
          // height when the counts land.
          <ul aria-busy="true" aria-label={t('chatView:chat.contextPanel.counting')} className="flex flex-col gap-1 pt-2.5">
            {CONTEXT_PARTS.map((key, i) => (
              <li key={key} aria-hidden="true" className={LEGEND_ROW}>
                <span className="size-2 flex-none animate-pulse rounded-[2px] bg-(--color-border-default)" />
                <span className="min-w-0 flex-1"><SkeletonBar className={PLACEHOLDER_WIDTHS[i]} /></span>
                <span className="flex-none"><SkeletonBar className="w-7" /></span>
              </li>
            ))}
          </ul>
        ) : stopped ? (
          <p className="pt-2.5 text-(--color-text-tertiary)">{t('chatView:chat.contextPanel.computerStopped')}</p>
        ) : null}
      </SwapCell>

      {/* The window's own figures. What the thread has used over all its
          runs, and what it cost, is the usage panel's under the composer. */}
      <dl className="mt-3 flex flex-col gap-1 rounded-lg border border-(--color-border-muted) px-2.5 py-2">
        <Row label={t('chatView:chat.contextPanel.compactAt')}>
          <span>
            <span className="font-medium">{compactNumber(threshold, locale)}</span>
            {contextLimit !== null && (
              <span className="text-(--color-text-tertiary)"> / {compactNumber(contextLimit, locale)}</span>
            )}
          </span>
        </Row>
        {lastRate !== null && !compacted && (
          <Row label={t('chatView:chat.contextPanel.lastCached')}>
            <span className="font-medium">{percent(lastRate, locale)}</span>
          </Row>
        )}
      </dl>
    </>
  );
}

function Row({ label, children }: { label: string; children: ReactNode }) {
  return (
    <div className="flex items-baseline justify-between gap-3">
      <dt className="min-w-0 truncate text-(--color-text-secondary)">{label}</dt>
      <dd className="flex flex-none items-baseline gap-2">{children}</dd>
    </div>
  );
}
