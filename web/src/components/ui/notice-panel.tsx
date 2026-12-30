import { useRef, type CSSProperties, type ReactNode } from 'react';
import type { LucideIcon } from 'lucide-react';

import { cn } from '@/lib/utils';

import { Loader } from './loader';

/**
 * How much a notice asks of the reader, said by its glyph alone: `quiet` is
 * information, `warning` something they can put right, `danger` a failure.
 */
export type NoticeTone = 'quiet' | 'warning' | 'danger';

const GLYPH: Record<NoticeTone, string> = {
  quiet: 'var(--color-text-tertiary)',
  warning: 'var(--color-warning)',
  danger: 'var(--color-icon-danger)',
};

/** Two buttons in a panel this narrow would leave the words half its width, so they go under them. */
const TWO_BUTTONS_NARROW = {
  words: 'group-has-[[data-slot=button]~[data-slot=button]]/notice:@max-xl:basis-full',
  actions: 'sm:group-has-[[data-slot=button]~[data-slot=button]]/notice:@max-xl:pb-1',
};

export interface NoticePanelProps {
  /** `busy` turns a loader in the glyph's place, for something under way. */
  icon: LucideIcon | 'busy';
  tone?: NoticeTone;
  /** What happened. Left out, the body is the whole notice and reads in the primary color. */
  title?: ReactNode;
  /** What to do about it, on the title's line where the two fit there. */
  children?: ReactNode;
  /**
   * Buttons beside the words, or under them and in line with them where they
   * would squeeze the words: two take more room than one. The one most likely to put things right is the default button,
   * where the reader has to act; where it goes on by itself, all are outlined.
   */
  actions?: ReactNode;
  /** `status` for one that arrives or changes with nobody acting. On the words alone, so its buttons aren't read out with them. */
  role?: 'status' | 'alert';
  /** Its buttons go as they are pressed, so the words take the focus from them. */
  keepsFocus?: boolean;
  className?: string;
  style?: CSSProperties;
}

/**
 * The one look a notice has, in a chat, over the composer or in settings: a
 * limit, a rule, a failure, a machine that is away. A hairline on the page's
 * own surface whatever it says, so a failed reply never floods the page with
 * red. It sets the size of its text and buttons, so every notice's are the
 * same. In the stack over the composer it takes the stack's corner and inset
 * (ChatView), and is opaque, since the transcript scrolls under it.
 */
export function NoticePanel({ icon: Icon, tone = 'quiet', title, children, actions, role, keepsFocus = false, className, style }: NoticePanelProps) {
  const words = useRef<HTMLDivElement>(null);
  return (
    <div
      data-slot="notice"
      className={cn(
        'group/notice @container flex gap-2.5 rounded-[var(--stack-row-radius,var(--cs-radius-box,0.75rem))] border border-(--color-border-default) bg-(--color-bg-page)',
        // The words keep 12px over and under them, a button 8px, so one line is as tall with a button as without.
        'py-2 pr-2 pl-[var(--stack-row-pad,0.875rem)] font-(family-name:--font-ui) text-[0.8125rem]/5 text-(--color-text-primary)',
        'max-sm:pr-3 max-sm:pl-[var(--stack-row-pad,0.75rem)]',
        actions && 'max-sm:pb-3',
        className,
      )}
      style={style}
    >
      <span aria-hidden="true" className="my-1 flex h-5 w-4 shrink-0 items-center justify-center" style={{ color: GLYPH[tone] }}>
        {Icon === 'busy' ? <Loader size={14} className="text-(--color-accent-primary)" /> : <Icon size={16} strokeWidth={1.75} />}
      </span>
      <div className="flex min-w-0 flex-1 flex-wrap items-center gap-x-4 gap-y-1.5">
        <div
          ref={words}
          tabIndex={keepsFocus ? -1 : undefined}
          role={role}
          className={cn('flex min-w-0 flex-[1_1_13.5rem] flex-wrap gap-x-2 py-1 pr-1.5 outline-none wrap-break-word', TWO_BUTTONS_NARROW.words)}
        >
          {title && <div className="max-w-full font-medium">{title}</div>}
          <div
            className={cn(
              'max-w-full space-y-1 empty:hidden',
              // A body of several lines, or a list, starts under the title.
              title && 'text-(--color-text-secondary) has-[>:nth-child(2)]:basis-full has-[ul]:basis-full',
            )}
          >
            {children}
          </div>
        </div>
        {actions && (
          <div
            className={cn(
              // On a phone they take the glyph's column too, for the room.
              'flex flex-wrap gap-1.5 max-sm:-ml-6.5 max-sm:basis-[calc(100%+1.625rem)]',
              TWO_BUTTONS_NARROW.actions,
              '**:data-[slot=button]:h-7 **:data-[slot=button]:px-2.5 **:data-[slot=button]:py-0 **:data-[slot=button]:text-xs',
              'max-sm:**:data-[slot=button]:h-8 max-sm:**:data-[slot=button]:flex-auto',
              '**:data-[variant=outline]:border-(--color-border-default) **:data-[variant=outline]:text-(--color-text-primary)',
            )}
            onClick={keepsFocus ? () => words.current?.focus() : undefined}
          >
            {actions}
          </div>
        )}
      </div>
    </div>
  );
}
