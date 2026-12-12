import React from 'react';
import { Link } from 'react-router';
import { useTranslation } from 'react-i18next';
import { MessagesSquare } from 'lucide-react';
import { cn } from '@/lib/utils';
import { useOpenLinkedThread } from '../hooks/useOpenLinkedThread';

/** The thread mark and the link's words, in the ink of the text around them. */
// A finger's width under a coarse pointer, and one line tall, so the box
// never lies over a link on the lines above and below.
const CHIP = cn(
  'tap-target [--tap-target-h:1.6em] inline-flex max-w-full items-center gap-1 rounded-md px-1.5 align-baseline leading-[1.45] no-underline',
  'bg-(--color-bg-hover) text-(--color-text-primary) transition-colors',
  '[overflow-wrap:anywhere] hover:bg-(--color-border-muted)',
  'outline-hidden focus-visible:ring-2 focus-visible:ring-ring',
);

/**
 * A link to one of the user's threads, drawn as a chip so it reads as a
 * conversation rather than a web page: the thread mark and the link's own
 * words, which are the thread's title when the agent wrote the link, so no
 * read per chip. A pasted address has no title in it and reads as a
 * conversation, the address a hover away. It opens in place, linked back to
 * the chat it sits in; a modified click opens a new tab, as any link does.
 * `plain` (a share, whose reader cannot open the sharer's threads) draws the
 * link's words alone, as text.
 */
export function ThreadLinkChip({
  threadId,
  route,
  pasted,
  plain,
  children,
}: {
  threadId: string;
  /** The route the link opens, for a new tab. */
  route: string;
  /** The link's words are its address, as a pasted link's are. */
  pasted: boolean;
  plain: boolean;
  children: React.ReactNode;
}): React.ReactElement {
  const { t } = useTranslation();
  const openThread = useOpenLinkedThread();
  if (plain) return <span>{children}</span>;
  const words = pasted ? t('chat.threadLink.pasted') : children;
  return (
    <Link
      to={route}
      data-thread-chip={threadId}
      title={pasted ? route : undefined}
      className={CHIP}
      onClick={(e) => {
        if (e.defaultPrevented || e.button !== 0 || e.metaKey || e.altKey || e.ctrlKey || e.shiftKey) return;
        e.preventDefault();
        // A link that also names a file or a place in the thread carries them
        // to it, linked back to this chat and past the leave guard as any open is.
        const { search, hash } = new URL(route, window.location.origin);
        openThread(threadId, undefined, undefined, search || hash ? { search, hash } : undefined);
      }}
    >
      <MessagesSquare aria-hidden className="h-[0.85em] w-[0.85em] shrink-0 text-(--color-text-tertiary)" />
      <span className="min-w-0">{words}</span>
    </Link>
  );
}
