import { useId, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { ArrowUpRight } from 'lucide-react';
import { cn } from '@/lib/utils';
import {
  RUN_FOCUS, RUN_HOVER, RUN_OPEN_BUTTON, RUN_ROW, RUN_TITLE, RunAvatar, RunFoldChevron, RunStatus,
} from '../messageList/runCard';

// A finger's width under a coarse pointer, and as tall as the row it sits in
// (a one-line row's 26px unless the row says more), so it never reaches the
// rows above and below.
const OPEN_LINK = 'tap-target [--tap-target-h:26px] relative z-10 inline-flex shrink-0 cursor-pointer items-center gap-0.5 rounded-sm text-xs font-medium text-(--color-text-secondary) outline-hidden transition-colors hover:text-(--color-text-primary) focus-visible:ring-2 focus-visible:ring-ring';

/** The way into a thread, above its row's stretched button so it takes its own click. */
export function OpenThreadLink({ onOpen, className, label }: {
  onOpen: () => void;
  className?: string;
  /** The words, where Open alone would not say which thread. */
  label?: string;
}) {
  const { t } = useTranslation();
  return (
    <button type="button" onClick={(event) => { event.stopPropagation(); onOpen(); }} className={cn(OPEN_LINK, className)}>
      {label ?? t('chatView:chat.messageSlip.open')}
      <ArrowUpRight aria-hidden className="h-3 w-3" />
    </button>
  );
}

/**
 * The row of a message or a fold of them: what it is, how it stands, where it
 * went, and the way into that thread. The title is the row's one way in
 * (`press`), stretched over the row so Open can sit above it. A row that
 * folds something shows a chevron (`expanded`). `compact` is the received
 * side's: a line among a transcript's report lines, with a bare glyph where
 * the sent side's row has an avatar, since an avatar would stand it taller
 * than the report lines it sits flush under.
 */
export function AgentMessageHead({
  lead, label, title, press, expanded, controls, unsent, meta, onOpenThread, compact = false, testId, state,
}: {
  lead: React.ReactNode;
  label: string;
  /** The hover title, when the label is cut short or has a hint to give. */
  title?: string;
  /** Opens or folds what the row stands for; without it the row is a label. */
  press?: () => void;
  expanded?: boolean;
  controls?: string;
  /** How many were not sent, in words. Never truncated: a refused send is
   *  the news, so the label gives way first. */
  unsent?: string;
  /** The second part of the row, after the label: where it stands, who it
   *  went to and where that is. */
  meta?: React.ReactNode;
  onOpenThread?: () => void;
  compact?: boolean;
  testId?: string;
  state?: string;
}) {
  const metaId = useId();
  const heading = <span className={cn(compact ? 'min-w-0 truncate font-medium text-(--color-text-primary)' : RUN_TITLE, 'block')}>{label}</span>;
  return (
    <div
      data-testid={testId}
      data-message-status={state}
      className={cn(
        compact
          ? 'group/run relative flex min-h-[26px] w-full min-w-0 items-center gap-1.5 rounded-md text-[0.78125rem] text-(--color-text-secondary) group-focus-visible/report:ring-2 group-focus-visible/report:ring-ring'
          : cn(RUN_ROW, RUN_FOCUS),
        press && (compact ? 'cursor-pointer hover:text-(--color-text-primary)' : RUN_HOVER),
      )}
    >
      {compact ? lead : <RunAvatar className="text-(--color-text-primary)">{lead}</RunAvatar>}
      <span className="flex min-w-0 items-center gap-2">
        {press ? (
          <button
            type="button"
            title={title ?? label}
            aria-expanded={expanded}
            aria-controls={controls}
            aria-describedby={meta ? metaId : undefined}
            onClick={press}
            className={cn(RUN_OPEN_BUTTON, 'shrink min-w-[5rem]')}
          >
            {heading}
          </button>
        ) : <span className="flex min-w-[5rem] shrink" title={title}>{heading}</span>}
        {unsent && (
          <span className="flex shrink-0 items-center text-[0.78125rem] leading-[1.3]">
            <RunStatus glyph="alert" danger words={unsent} />
          </span>
        )}
        {meta && (
          <span
            id={metaId}
            className="flex min-w-0 shrink items-center gap-1.5 overflow-hidden text-[0.78125rem] leading-[1.3] text-(--color-text-secondary)"
          >
            {meta}
          </span>
        )}
      </span>
      <span className="flex items-center gap-2">
        {onOpenThread && <OpenThreadLink onOpen={onOpenThread} className={compact ? undefined : '[--tap-target-h:36px]'} />}
        {expanded !== undefined && <RunFoldChevron open={expanded} />}
      </span>
    </div>
  );
}

/**
 * Messages that came together, as one row, closed until clicked: what they
 * are, how many, and when they all went to one agent, its conversation and the
 * way in. Opened, the messages' lines (`children`), under headings of their
 * own where the caller sets them.
 */
export function AgentMessageFold({
  children, testId, compact = false, ...head
}: Omit<Parameters<typeof AgentMessageHead>[0], 'press' | 'expanded' | 'controls'> & { children: React.ReactNode }) {
  const [open, setOpen] = useState(false);
  const listId = useId();
  return (
    <div className="min-w-0 max-w-full" data-testid={testId}>
      <AgentMessageHead {...head} compact={compact} press={() => setOpen((v) => !v)} expanded={open} controls={listId} />
      {open && (
        <div id={listId} className={compact ? 'pl-[18px]' : 'ml-[22px] border-l border-(--color-border-muted) pl-2'}>
          {children}
        </div>
      )}
    </div>
  );
}
