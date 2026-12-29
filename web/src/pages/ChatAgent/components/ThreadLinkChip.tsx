import React from 'react';
import { Link } from 'react-router';
import { useTranslation } from 'react-i18next';
import { MessagesSquare } from 'lucide-react';
import { cn } from '@/lib/utils';
import { useOpenLinkedThread } from '../hooks/useOpenLinkedThread';
import { useThreadHandleLookup } from '../hooks/useThreadHandles';
import { threadPath } from '../utils/chatRoutes';

/** The thread mark and the link's words, in the ink of the text around them. */
// It wraps as the words around it do, so a long title fills the line it starts
// on, each part with round ends. It takes no height past its words': the parts
// sit on neighbouring lines and would touch. A clear border over the line's
// leading gives a finger the rest of the line's height.
const CHIP = cn(
  'box-decoration-clone border-y-2 border-transparent bg-clip-padding [border-radius:6px/8px] px-1.5 no-underline',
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
  workspaceId,
  route,
  pasted,
  plain,
  mark = <MessagesSquare aria-hidden className="h-[0.85em] w-[0.85em] shrink-0 text-(--color-text-tertiary)" />,
  children,
}: {
  threadId: string;
  /** The thread's workspace, where the link already knows it. */
  workspaceId?: string;
  /** The route the link opens, for a new tab. */
  route: string;
  /** The link's words are its address, as a pasted link's are. */
  pasted: boolean;
  plain: boolean;
  /** What stands before the words: the thread mark, or a bot's face for its chat. */
  mark?: React.ReactNode;
  children: React.ReactNode;
}): React.ReactElement {
  const { t } = useTranslation();
  const openThread = useOpenLinkedThread();
  if (plain) return <span>{children}</span>;
  const words = pasted ? t('chatView:chat.threadLink.pasted') : children;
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
        openThread(threadId, workspaceId, undefined, search || hash ? { search, hash } : undefined);
      }}
    >
      {/* The joiner after the mark keeps it on the line of the first word. A
          finger's width is measured from the mark, 9px off its center to begin
          where the chip does, since the chip itself may be in two parts. */}
      <span aria-hidden className="mr-1 after:content-['\2060']">
        <span className="tap-target inline-flex align-[-0.125em] [--tap-target-h:1.6em] [--tap-target-x:9px]">{mark}</span>
      </span>
      {words}
    </Link>
  );
}

/**
 * A link to a thread by its handle (`/chat/t/launch-plan-4821`), drawn as the
 * thread's chip. The handle is read as the handle links read it, so a click
 * opens the thread by its id, linked back like any thread link. Until the
 * read answers, the click takes the handle's route, which the chat reads in
 * place. A handle known to name no thread the person reaches is the link's
 * words alone, as a bare handle is.
 */
export function ThreadHandleLinkChip({
  handle,
  route,
  ...chip
}: {
  handle: string;
  route: string;
  pasted: boolean;
  plain: boolean;
  children: React.ReactNode;
}): React.ReactElement {
  const { hit, missing } = useThreadHandleLookup(chip.plain ? null : handle);
  if (!hit) return <ThreadLinkChip threadId={handle} route={route} {...chip} plain={chip.plain || missing} />;
  const place = route.slice(route.split(/[?#]/, 1)[0].length);
  return <ThreadLinkChip threadId={hit.thread_id} workspaceId={hit.workspace_id} route={threadPath(hit.thread_id) + place} {...chip} />;
}
