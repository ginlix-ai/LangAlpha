/**
 * The messages queued for after the running turn, in a tray on the composer's
 * top edge: oldest first, the order they go out in. It keeps its place while
 * the transcript scrolls and grows, and each row can still be sent into the
 * running turn, taken back to the composer or cancelled.
 */
import { useState, type MouseEvent, type RefObject } from 'react';
import { useTranslation } from 'react-i18next';
import { AlertCircle, ArrowUp, ListEnd, Paperclip, Pencil, X, type LucideIcon } from 'lucide-react';
import type { ChatInputHandle } from '@/components/ui/chat-input';
import { Disclosure } from '@/components/ui/Disclosure';
import { ListFold } from '@/components/ui/ListFold';
import { Tooltip, TooltipContent, TooltipProvider, TooltipTrigger } from '@/components/ui/tooltip';
import { toast } from '@/components/ui/use-toast';
import { useUser } from '@/hooks/useUser';
import { AnimatePresence } from '@/lib/framer';
import { cn } from '@/lib/utils';
import type { QueuedTurn } from '../../session/queuedTurns';

type Act = (requestKey: string) => Promise<void>;

/** What the tray reads and does, all of it `useChatMessages`'s. */
interface QueueSource {
  queuedTurns: readonly QueuedTurn[];
  isLoading: boolean;
  sendQueuedNow: Act;
  editQueued: Act;
  cancelQueued: Act;
}

export function QueuedTray({ chat, composer, statusFolding = false }: {
  chat: QueueSource;
  composer: RefObject<ChatInputHandle | null>;
  /** The status chips above are running into the composer or out of it
   *  (`trayLiquid`), and pass behind this tray. Only then is it raised: the
   *  composer's own menus open over it. */
  statusFolding?: boolean;
}) {
  const { t } = useTranslation();
  const rows = chat.queuedTurns;
  return (
    <>
      <span role="status" className="sr-only">{rows.some((r) => r.refused) ? t('chatView:chat.queue.refusedStatus') : ''}</span>
      <Disclosure open={rows.length > 0}>
        <TooltipProvider delayDuration={300}>
          {/* Open at the foot, where the composer's own edge closes it. Past four
              rows it scrolls, cutting the fifth so it shows there is more. */}
          <section
            aria-label={t('chatView:chat.queue.label')}
            data-testid="queued-tray"
            className={cn(
              'mx-4 max-h-[152px] overflow-y-auto rounded-t-[min(12px,var(--cs-composer-stack-radius,16px))] border border-b-0 border-(--color-border-muted) bg-(--color-bg-card) p-1',
              statusFolding && 'relative z-20',
            )}
          >
            <AnimatePresence initial={false}>
              {rows.map((row) => (
                <ListFold key={row.requestKey}>
                  <QueuedRow row={row} chat={chat} composer={composer} />
                </ListFold>
              ))}
            </AnimatePresence>
          </section>
        </TooltipProvider>
      </Disclosure>
    </>
  );
}

function QueuedRow({ row, chat, composer }: { row: QueuedTurn; chat: QueueSource; composer: RefObject<ChatInputHandle | null> }) {
  const { t } = useTranslation();
  const { user } = useUser();
  const [acting, setActing] = useState(false);
  const theirs = !!row.sender && row.sender.userId !== user?.user_id;
  // Nothing to act on until the server holds it.
  const busy = acting || row.heldAt === null;
  const run = (act: Act, { write = false } = {}) => async (event: MouseEvent<HTMLButtonElement>) => {
    if (busy) return;
    // A button pressed from the keyboard goes with its row, and the focus
    // with it. A tap leaves the focus alone, so no phone keyboard comes up.
    const focuses = write || event.currentTarget.matches(':focus-visible');
    setActing(true);
    try {
      await act(row.requestKey);
      if (focuses) composer.current?.focus();
    } catch {
      // Still queued, so the buttons are there to press again.
      toast({ description: t('chatView:chat.queue.actionFailed'), variant: 'destructive' });
    }
    setActing(false);
  };
  const words = row.content.trim();
  const carries = row.carries.join(', ');
  return (
    <div className="flex h-8 items-center gap-2 pl-2 pr-0.5 text-[13px]" data-testid="queued-turn">
      {row.refused
        ? <AlertCircle aria-hidden="true" className="h-3.5 w-3.5 shrink-0 text-(--color-warning)" />
        : <ListEnd aria-hidden="true" className="h-3.5 w-3.5 shrink-0 text-(--color-text-tertiary)" />}
      <span className="flex min-w-0 flex-1 items-center gap-2" title={t(row.refused ? 'chatView:chat.queue.refusedHint' : 'chatView:chat.queue.hint')}>
        {theirs && row.sender?.name && <span className="shrink-0 text-(--color-text-tertiary)">{row.sender.name}</span>}
        {words && <span className="truncate text-(--color-text-secondary)">{words}</span>}
        {row.refused && <span className="shrink-0 text-xs text-(--color-warning)">{t('chatView:chat.queue.refused')}</span>}
        {carries && (
          <span className={cn('flex items-center gap-1 text-xs text-(--color-text-tertiary)', words ? 'max-w-[40%] shrink-0' : 'min-w-0')}>
            <Paperclip aria-hidden="true" className="h-3 w-3 shrink-0" />
            <span className="truncate">{carries}</span>
          </span>
        )}
      </span>
      {!theirs && (
        <span className="flex shrink-0 items-center">
          {chat.isLoading && !row.needsOwnTurn && (
            <RowButton icon={ArrowUp} label={t('chatView:chat.actions.sendNow')} busy={busy} onPress={run(chat.sendQueuedNow)} />
          )}
          <RowButton icon={Pencil} label={t('chatView:chat.queue.edit')} busy={busy} onPress={run(chat.editQueued, { write: true })} />
          <RowButton icon={X} label={t('chatView:chat.queue.cancel')} busy={busy} onPress={run(chat.cancelQueued)} />
        </span>
      )}
    </div>
  );
}

function RowButton({ icon: Icon, label, busy, onPress }: { icon: LucideIcon; label: string; busy: boolean; onPress: (event: MouseEvent<HTMLButtonElement>) => void }) {
  return (
    <Tooltip>
      <TooltipTrigger asChild>
        <button
          type="button"
          aria-label={label}
          aria-disabled={busy || undefined}
          onClick={onPress}
          className={cn(
            'press tap-target grid h-7 w-7 place-items-center rounded-md text-(--color-text-tertiary) [--tap-target-w:28px]',
            busy ? 'cursor-default opacity-50' : 'hover:bg-(--color-bg-hover) hover:text-(--color-text-primary)',
          )}
        >
          <Icon aria-hidden="true" className="h-3.5 w-3.5" />
        </button>
      </TooltipTrigger>
      <TooltipContent>{label}</TooltipContent>
    </Tooltip>
  );
}
