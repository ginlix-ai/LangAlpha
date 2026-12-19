/**
 * What the two cards asking for a hand-off (the regular one and a bot's) draw
 * alike, since both answer the same proposal: the brief, and the answers under
 * it. Each card keeps its own heading, margins and approve buttons.
 */
import { useId, useLayoutEffect, useRef, useState, type ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { Check, ChevronDown } from 'lucide-react';
import { Button } from '@/components/ui/button';
import type { useApproveAlways } from '@/hooks/useAutoApprove';
import { cn } from '@/lib/utils';
import Markdown from '../Markdown';
import { plainBrief, type ProposalData } from './handoffModel';

/** The answers: 28px pills in the app's button colors. */
export const ANSWER = 'h-7 cursor-pointer rounded-full px-[13px] text-[0.78125rem] font-medium disabled:cursor-default';

/**
 * The brief, written for an analyst who sees nothing else and so often long:
 * two lines, and the rest in place on request. `className` places it under
 * the card's heading.
 */
export function HandoffBrief({ question, className }: { question: string; className: string }) {
  const { t } = useTranslation();
  const [expanded, setExpanded] = useState(false);
  const briefId = useId();
  const brief = plainBrief(question);
  const clampRef = useRef<HTMLParagraphElement>(null);
  const [clamped, setClamped] = useState(false);
  // Measured on the clamped line as it rewraps with the column. While the
  // brief is open the clamp is not drawn, so the last reading holds and the
  // control that closes it stays.
  useLayoutEffect(() => {
    const el = clampRef.current;
    if (!el) return;
    const measure = () => setClamped(el.scrollHeight > el.clientHeight + 1);
    measure();
    if (typeof ResizeObserver === 'undefined') return;
    const observer = new ResizeObserver(measure);
    observer.observe(el);
    return () => observer.disconnect();
  }, [expanded, brief]);

  return (
    <>
      {expanded ? (
        <div id={briefId} className={cn(className, 'text-(--color-text-secondary)')}>
          <Markdown variant="compact" content={question} className="text-[0.8125rem] leading-relaxed" />
        </div>
      ) : (
        <p id={briefId} ref={clampRef} className={cn(className, 'line-clamp-2 text-[0.8125rem] leading-[1.55] text-(--color-text-secondary)')}>
          {brief}
        </p>
      )}
      {(clamped || expanded) && (
        <button
          type="button"
          aria-expanded={expanded}
          aria-controls={briefId}
          onClick={() => setExpanded((open) => !open)}
          className="mt-1.5 inline-flex cursor-pointer items-center gap-[3px] rounded-sm text-xs font-medium text-(--color-text-primary) underline-offset-2 hover:underline"
        >
          {expanded ? t('chatView:chat.analystCard.briefLess') : t('chatView:chat.analystCard.briefMore')}
          <ChevronDown aria-hidden className={cn('h-3 w-3 transition-transform motion-reduce:transition-none', expanded && 'rotate-180')} />
        </button>
      )}
    </>
  );
}

/** How a card's own approve buttons answer. */
export interface Approvals {
  approve: () => void;
  approveAlways: () => void;
  saving: boolean;
}

/**
 * The card's footer: whether to report back, Decline, and the card's approve
 * buttons (`children`), which carry the report-back choice. `className` pads
 * and fills the footer, `labelClassName` colors the checkbox's label.
 */
export function HandoffAnswers({ proposal, always, onApprove, onReject, className, labelClassName, children }: {
  proposal: ProposalData;
  always: ReturnType<typeof useApproveAlways>;
  onApprove?: (overrides?: { report_back?: boolean }) => void;
  onReject?: () => void;
  className: string;
  labelClassName: string;
  children: (approvals: Approvals) => ReactNode;
}) {
  const { t } = useTranslation();
  const [reportBack, setReportBack] = useState(proposal.report_back ?? true);
  const { approveAlways, saving } = always;
  const approve = () => onApprove?.({ report_back: reportBack });

  return (
    // Narrow, the answers wrap under the checkbox and keep to the right.
    <div className={cn('flex flex-wrap items-center gap-x-1.5 gap-y-2 border-t border-(--color-border-subtle)', className)}>
      {/* Locked while "Always approve" saves: its approval already holds this choice. */}
      <label className={cn('mr-auto flex items-center gap-2 text-[0.78125rem]', labelClassName, saving ? 'cursor-default opacity-60' : 'cursor-pointer')}>
        <input type="checkbox" className="peer sr-only" checked={reportBack} disabled={saving} onChange={(e) => setReportBack(e.target.checked)} />
        <span
          aria-hidden
          className={cn(
            'flex h-[15px] w-[15px] shrink-0 items-center justify-center rounded-[4px] border transition-colors',
            'peer-focus-visible:outline-2 peer-focus-visible:outline-offset-2 peer-focus-visible:outline-(--color-focus-ring)',
            reportBack
              ? 'border-(--color-btn-primary-bg) bg-(--color-btn-primary-bg) text-(--color-btn-primary-text)'
              : 'border-(--color-border-strong) bg-(--color-bg-card)',
          )}
        >
          {reportBack && <Check className="h-[11px] w-[11px] stroke-[2.5]" />}
        </span>
        {t('chatView:chat.analystCard.reportBack')}
      </label>
      <span className="ml-auto flex items-center gap-1.5">
        <Button
          type="button"
          variant="ghost"
          disabled={saving}
          onClick={() => onReject?.()}
          className={cn(ANSWER, 'px-2.5 text-(--color-text-secondary) hover:bg-transparent hover:text-(--color-text-primary)')}
        >
          {t('chatView:chat.analystCard.decline')}
        </Button>
        {children({ approve, approveAlways: () => approveAlways(approve), saving })}
      </span>
    </div>
  );
}
