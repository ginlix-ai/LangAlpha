/**
 * The nav tree's small marks, shared by its rows and the sidebar's Bots
 * section: a thread's run state (spinner, ring, dot), the unread dot, the
 * disclosure chevron, and the columns a thread row's glyph and title sit in.
 */
import React from 'react';
import { useTranslation } from 'react-i18next';
import { Loader } from '@/components/ui/loader';
import { useThreadFlags } from '@/lib/threadLifecycle/store';

// The disclosure chevron turns a quarter when its row opens. A CSS transition,
// so a remount renders at the resting angle and only a toggle turns it.
export const CHEVRON_CLASS = 'h-4 w-4 transition-transform duration-fold';

/** A workspace's thread title starts here, past the glyph column under its
 *  folder icon. */
export const THREAD_INDENT = 28;
/** The run-state glyph's column, and the room between it and the title. */
export const GLYPH_SIZE = 16;
export const GLYPH_GAP = 4;

/** A thread's run state as the tree marks it (spinner, ring, dot), or
 *  nothing when it is idle and seen. The thread row sets it in its gutter;
 *  a bot's row, which stands for its conversation, at its end. */
export function ThreadStateMark({ tid, isCurrentThread, className, style }: {
  tid: string;
  isCurrentThread: boolean;
  className?: string;
  style?: React.CSSProperties;
}) {
  const { t } = useTranslation();
  const { isRunning, needsInput, isUnseen } = useThreadFlags(tid);
  if (!isRunning && !needsInput && !(isUnseen && !isCurrentThread)) return null;
  return (
    <span className={className} style={style}>
      {isRunning ? (
        <Loader
          size={13}
          label={t('chat.taskCard.statusRunning')}
          className="text-(--color-accent-primary)"
        />
      ) : needsInput ? (
        <NeedsInputMark />
      ) : (
        <UnseenMark label={t('nav.threadUnseen')} />
      )}
    </span>
  );
}

/** A thread waiting on its person, or a folded section holding one, which
 *  finds it among its rows by this class (Sidebar.css). */
export function NeedsInputMark() {
  const { t } = useTranslation();
  return (
    <span
      role="img"
      aria-label={t('nav.threadNeedsInput')}
      className="nav-needs-input rounded-full"
      style={{ width: 7, height: 7, border: '1.5px solid var(--color-accent-primary)' }}
    />
  );
}

/** The tree's one unread mark: a thread finished unseen, or a closed shared
 *  workspace holding one. */
export function UnseenMark({ label }: { label: string }) {
  return (
    <span
      role="img"
      aria-label={label}
      className="rounded-full"
      style={{ width: 6, height: 6, background: 'var(--color-accent-primary)' }}
    />
  );
}
