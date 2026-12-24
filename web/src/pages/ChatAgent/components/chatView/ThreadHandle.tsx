/**
 * The thread's handle in the chat header (`nvda-margins-4821`), small and in
 * the data face, which copies it on a click so the person can hand it to a
 * bot ("check on nvda-margins-4821"). Nothing shows for a thread without
 * one, which is every thread of a deployment with handles off.
 */
import React, { useEffect, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Check } from 'lucide-react';
import { InPlaceSwap } from '@/components/ui/inPlaceSwap';
import { copyText } from '@/lib/clipboard';
import { toast } from '@/components/ui/use-toast';
import { cn } from '@/lib/utils';
import { useLiveThread } from '../../utils/threadQueries';

/** How long "Copied" stands in for the handle. */
const COPIED_MS = 1500;

export function ThreadHandle({ threadId, className }: {
  /** The thread in view; null or `__default__` before it exists. */
  threadId: string | null | undefined;
  className?: string;
}): React.ReactElement | null {
  const thread = useLiveThread(threadId);
  const handle = thread?.handle?.trim() ?? '';
  if (!handle) return null;
  return <ThreadHandleCopy handle={handle} className={className} />;
}

/**
 * A thread's handle as a button that copies it, for the header and for the
 * sidebar's hover card.
 */
export function ThreadHandleCopy({ handle, className }: { handle: string; className?: string }): React.ReactElement {
  const { t } = useTranslation();
  const [copied, setCopied] = useState(false);
  const timer = useRef<ReturnType<typeof setTimeout> | null>(null);
  useEffect(() => () => {
    if (timer.current) clearTimeout(timer.current);
  }, []);

  // Confirmed once the write lands; a second copy restarts the one timer.
  const copy = (e: React.MouseEvent) => {
    // The phone's header scrolls the chat to its top on a tap.
    e.stopPropagation();
    copyText(handle).then(() => {
      setCopied(true);
      if (timer.current) clearTimeout(timer.current);
      timer.current = setTimeout(() => setCopied(false), COPIED_MS);
    }).catch(() => {
      // The button cannot show a failure in place; the row menu's copy says it the same way.
      toast({ variant: 'destructive', title: t('chat.threadHandle.copyFailed') });
    });
  };
  const label = t('chat.threadHandle.copy');
  return (
    <button
      type="button"
      onClick={copy}
      title={label}
      aria-label={`${label}: ${handle}`}
      data-testid="thread-handle"
      className={cn(
        'tap-target flex max-w-full shrink-0 items-center rounded px-1 -mx-1 py-0.5 text-(--color-text-tertiary) whitespace-nowrap',
        'transition-colors hover:text-(--color-text-secondary) hover:bg-(--color-border-muted)',
        'outline-hidden focus-visible:ring-2 focus-visible:ring-ring',
        className,
      )}
    >
      <InPlaceSwap
        swapped={copied}
        className="min-w-0 grid-cols-1"
        from={<span className="truncate font-mono text-[0.6875rem] leading-4">{handle}</span>}
        to={<span className="inline-flex items-center gap-1 text-xs leading-4"><Check aria-hidden className="h-3 w-3" />{t('common.copied')}</span>}
      />
      <span role="status" aria-live="polite" className="sr-only">{copied ? t('common.copied') : ''}</span>
    </button>
  );
}
