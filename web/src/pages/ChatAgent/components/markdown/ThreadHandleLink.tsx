/**
 * A thread's handle in an agent's words (`nvda-margins-4821`), as a link to
 * that thread once the handle is known to be one of the person's threads'.
 * Until then, and for good when it names none, it is drawn exactly as the
 * words were, so text that only looks like a handle never changes. The
 * token is marked by `rehypeThreadHandles`, which `TextMessageContent` runs
 * only for an agent's words (`linkHandles`) where the feature is on.
 */
import type { ReactNode } from 'react';
import { Link } from 'react-router';
import { useTranslation } from 'react-i18next';
import { Tooltip, TooltipContent, TooltipProvider, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';
import { useLinkActions } from '../../contexts/LinkActionsContext';
import { useOpenLinkedThread } from '../../hooks/useOpenLinkedThread';
import { useThreadByHandle } from '../../hooks/useThreadHandles';
import { threadPath } from '../../utils/chatRoutes';


/** Mono like the code it is, in the thread chip's fill (ThreadLinkChip), with
 *  a dotted rule under it so it reads as something to open. One line tall,
 *  a finger's width under a coarse pointer. */
const LINK = cn(
  'tap-target [--tap-target-h:1.6em] inline rounded-[4px] px-1 py-px font-mono text-[0.85em] whitespace-nowrap',
  'bg-(--color-bg-hover) text-(--color-text-primary) transition-colors hover:bg-(--color-border-muted)',
  'underline decoration-dotted decoration-(--color-text-quaternary) underline-offset-[3px]',
  'outline-hidden focus-visible:ring-2 focus-visible:ring-ring',
);

export function ThreadHandleLink({ 'data-handle': handle, children }: { 'data-handle'?: string; children?: ReactNode; [prop: string]: unknown }) {
  const { t } = useTranslation();
  const { threads } = useLinkActions();
  const openThread = useOpenLinkedThread();
  // A share's reader cannot open the sharer's threads, so it asks nothing.
  const hit = useThreadByHandle(threads && handle ? handle : null);
  if (!hit) return <>{children}</>;
  const route = threadPath(hit.thread_id);
  return (
    <TooltipProvider delayDuration={300}>
      <Tooltip>
        <TooltipTrigger asChild>
          <Link
            to={route}
            data-thread-handle={hit.thread_id}
            className={LINK}
            onClick={(e) => {
              if (e.defaultPrevented || e.button !== 0 || e.metaKey || e.altKey || e.ctrlKey || e.shiftKey) return;
              e.preventDefault();
              openThread(hit.thread_id, hit.workspace_id);
            }}
          >
            {handle}
          </Link>
        </TooltipTrigger>
        <TooltipContent side="top" className="max-w-72">
          {hit.title?.trim() || t('chatView:chat.threadHandle.untitled')}
        </TooltipContent>
      </Tooltip>
    </TooltipProvider>
  );
}
