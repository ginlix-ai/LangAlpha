import React, { useRef, useState, useLayoutEffect } from 'react';
import { useTranslation } from 'react-i18next';
import { ArrowUpRight, Bot, Clock } from 'lucide-react';
import { cn } from '@/lib/utils';
import { useOpenLinkedThread } from '../../hooks/useOpenLinkedThread';
import Markdown from '../Markdown';
import { OPEN_ACTION } from '../analystHandoff/HandoffParts';
import { useMessageActions } from '../messageList/MessageActionsContext';
import { CAPTION, LINKED } from '../messageList/MessageProvenance';
import type { AgentMessage } from '../messageList/messagePredicates';
import { countWords } from './messageText';
import { agentMessageSender } from './sender';

/** A message taller than this many `em` of its own text is clipped under a fade. */
const CLIP_EM = 8.5;

/**
 * Whether `el`'s content is taller than `CLIP_EM`, read off the rendered box
 * (its scroll height, which a clip does not shorten) and kept current as the
 * text reflows, since a table or a heading can make a short message tall.
 */
function useTallerThanClip(ref: React.RefObject<HTMLDivElement | null>, text: string | null): boolean {
  // The text found tall, so a new text is measured afresh.
  const [tallText, setTallText] = useState<string | null>(null);
  useLayoutEffect(() => {
    const el = ref.current;
    if (!el) return;
    const measure = () => {
      const em = parseFloat(getComputedStyle(el).fontSize) || 16;
      // Latched: the clipped preview sets headings at body size, which can
      // bring it under the limit, and unclipping would grow it back.
      if (el.scrollHeight > em * CLIP_EM + 1) setTallText(text);
    };
    measure();
    const observer = new ResizeObserver(measure);
    observer.observe(el);
    // Clipped, the box itself stops growing; its content still does.
    if (el.firstElementChild) observer.observe(el.firstElementChild);
    return () => observer.disconnect();
  }, [ref, text]);
  return text !== null && tallText === text;
}

/**
 * Another thread's agent's message, on the agent's side as everything
 * another agent sends is, under a caption naming who sent it, which leads to
 * their thread. The box is outlined and unfilled, so it never reads as this
 * thread's own reply. A share drops the text and keeps the caption. A long one is
 * clipped under a fade, with its length and a way to the whole of it in the
 * panel, or open in place where there is no panel (a share).
 */
export function ReceivedMessageBox({ provenance, readOnly }: { provenance: AgentMessage; readOnly?: boolean }): React.ReactElement {
  const { t } = useTranslation();
  const openThread = useOpenLinkedThread();
  const { onOpenAgentMessage } = useMessageActions();
  const { threadId, workspaceId, text, messageId } = provenance;
  const clipRef = useRef<HTMLDivElement>(null);
  const tall = useTallerThanClip(clipRef, text);
  const [expanded, setExpanded] = useState(false);
  const clipped = tall && !expanded;
  const caption = t('chatView:chat.provenance.sentMessage', { sender: agentMessageSender(provenance, t) });
  const Icon = provenance.senderKind === 'automation' ? Clock : Bot;
  const content = (
    <>
      <Icon aria-hidden className="h-3 w-3 shrink-0" />
      <span className="min-w-0 truncate">{caption}</span>
    </>
  );
  return (
    <div className="flex min-w-0 max-w-[80%] flex-col items-start">
      <div className="flex min-w-0 max-w-full items-center gap-3 pb-1.5">
        {threadId && !readOnly ? (
          <button type="button" className={cn(LINKED, 'tap-target [--tap-target-h:28px]')} title={caption} onClick={() => openThread(threadId, workspaceId)}>
            {content}
            <ArrowUpRight aria-hidden className="h-3 w-3 shrink-0" />
          </button>
        ) : <span className={CAPTION} title={caption}>{content}</span>}
      </div>
      {text && (
        <div
          data-testid="agent-message-text"
          className="max-w-full overflow-hidden rounded-[var(--cs-radius-box,0.75rem)] border border-(--color-border-default) px-4 py-3 text-(--color-text-primary) wrap-break-word"
        >
          <div
            ref={clipRef}
            className={cn('text-base', clipped && 'relative overflow-hidden [&_:is(h1,h2,h3,h4)]:my-1 [&_:is(h1,h2,h3,h4)]:text-[1em]! [&_:is(h1,h2,h3,h4)]:leading-snug!')}
            style={clipped ? { maxHeight: `${CLIP_EM}em` } : undefined}
          >
            <Markdown variant="chat" content={text} className="text-base" />
            {clipped && (
              <div
                aria-hidden
                data-testid="agent-message-fade"
                className="pointer-events-none absolute inset-x-0 bottom-0 h-[3em] bg-linear-to-t from-(--color-bg-page) to-transparent"
              />
            )}
          </div>
        </div>
      )}
      {text && clipped && (
        <div className="flex items-center gap-1.5 pt-1.5 text-xs leading-4 text-(--color-text-tertiary)">
          <button
            type="button"
            className={cn(OPEN_ACTION, 'tap-target [--tap-target-h:28px]')}
            onClick={() => (onOpenAgentMessage ? onOpenAgentMessage(messageId) : setExpanded(true))}
          >
            {t('chatView:chat.provenance.showAll')}
          </button>
          <span aria-hidden>·</span>
          <span>{t('chatView:chat.provenance.messageWords', { count: countWords(text) })}</span>
        </div>
      )}
    </div>
  );
}

