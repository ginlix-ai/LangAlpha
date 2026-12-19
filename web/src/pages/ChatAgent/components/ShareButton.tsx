import { Share2 } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { Popover, PopoverContent, PopoverTrigger } from '@/components/ui/popover';
import { useThreadShareStatus } from '../hooks/useThreadShareStatus';
import { ThreadSharePanel } from './ThreadSharePanel';

interface ThreadShareProps {
  threadId: string;
  /** The workspace whose shared files the popover lists; null hides the list. */
  workspaceId?: string | null;
  /** A bot's conversation, which cannot be published. */
  botConversation?: boolean;
}

/**
 * The share popover's body, for a `Popover` whose trigger or anchor is the
 * caller's: this file's button, or a phone header's overflow menu.
 */
export function ThreadSharePopoverContent({ threadId, workspaceId = null, botConversation = false }: ThreadShareProps) {
  return (
    <PopoverContent
      align="end"
      sideOffset={8}
      className="w-80 p-0 rounded-lg shadow-lg"
      style={{
        backgroundColor: 'var(--color-bg-elevated, var(--color-bg-card))',
        borderColor: 'var(--color-border-muted)',
      }}
    >
      <ThreadSharePanel
        key={threadId}
        threadId={threadId}
        workspaceId={workspaceId}
        botConversation={botConversation}
      />
    </PopoverContent>
  );
}

/**
 * ShareButton -- Toggle public sharing for a thread, with permission controls.
 * Shows a popover with share toggle, URL copy, and permission checkboxes.
 */
export default function ShareButton({
  initialIsShared = false, ...share
}: ThreadShareProps & { initialIsShared?: boolean }) {
  const { t } = useTranslation();
  // The thread's cached status, shared with every share panel; the thread
  // load's answer stands in until it arrives.
  const { data } = useThreadShareStatus(share.threadId);
  const isShared = data ? data.is_shared === true : initialIsShared;

  // Radix owns dismissal: Escape and an outside press close it, and a keyboard
  // close hands focus back to the trigger.
  return (
    <Popover>
      <PopoverTrigger asChild>
        {/* Sized as the files toggle beside it is: the panel's own button
            size on desktop, a touch target on mobile. */}
        <button
          type="button"
          className="transition-colors p-2 rounded-md md:p-1.5 md:rounded-[4px] hover:bg-(--color-border-muted) data-[state=open]:bg-(--color-border-muted)"
          style={{
            color: isShared ? 'var(--color-accent-primary)' : 'var(--color-text-primary)',
          }}
          title={t('filePanel:share.shareConversation')}
        >
          <Share2 className="size-5 md:size-4" />
        </button>
      </PopoverTrigger>
      <ThreadSharePopoverContent {...share} />
    </Popover>
  );
}
