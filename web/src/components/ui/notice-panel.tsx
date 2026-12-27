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

export interface NoticePanelProps {
  /** `busy` turns a loader in the glyph's place, for something under way. */
  icon: LucideIcon | 'busy';
  tone?: NoticeTone;
  /** Left out, the body is the whole notice and reads in the primary color. */
  title?: ReactNode;
  children?: ReactNode;
  /** Buttons beside the words, under them where the panel is too narrow for both. */
  actions?: ReactNode;
  /** `status` for one that arrives or changes with nobody acting. On the words alone, so its buttons aren't read out with them. */
  role?: 'status' | 'alert';
  /** Its buttons go as they are pressed, so the words take the focus from them. */
  keepsFocus?: boolean;
  className?: string;
  style?: CSSProperties;
}

/**
 * The one panel a notice in a chat or in settings reads as: a limit, a rule,
 * a failure. A neutral surface whatever it says, so a failed reply never
 * floods the page with red. In the stack over the composer it takes the
 * stack's corner and inset (ChatView), and is opaque, since the transcript
 * scrolls under it.
 */
export function NoticePanel({ icon: Icon, tone = 'quiet', title, children, actions, role, keepsFocus = false, className, style }: NoticePanelProps) {
  const words = useRef<HTMLDivElement>(null);
  return (
    <div
      className={cn(
        'flex items-start gap-3 rounded-[var(--stack-row-radius,var(--radius-lg))] py-3 pr-4 pl-[var(--stack-row-pad,1rem)] text-sm',
        className,
      )}
      style={{ backgroundColor: 'var(--color-bg-tool-card)', color: 'var(--color-text-primary)', ...style }}
    >
      <span aria-hidden="true" className="flex h-5 w-4.5 shrink-0 items-center justify-center" style={{ color: GLYPH[tone] }}>
        {Icon === 'busy' ? <Loader size={16} /> : <Icon size={18} strokeWidth={1.75} />}
      </span>
      <div className="flex min-w-0 flex-1 flex-wrap items-center gap-x-4 gap-y-2.5">
        <div ref={words} tabIndex={keepsFocus ? -1 : undefined} role={role} className="min-w-0 flex-[1_1_15rem] outline-none wrap-break-word">
          {title && <div className="font-medium">{title}</div>}
          <div
            className={cn('space-y-1 empty:hidden', title && 'mt-0.5 text-[0.8125rem]')}
            style={title ? { color: 'var(--color-text-secondary)' } : undefined}
          >
            {children}
          </div>
        </div>
        {actions && (
          <div className="flex flex-wrap gap-2" onClick={keepsFocus ? () => words.current?.focus() : undefined}>{actions}</div>
        )}
      </div>
    </div>
  );
}
