import type { ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { ArrowUpRight, Mail } from 'lucide-react';
import Markdown from '../Markdown';
import { useLinkActions } from '../../contexts/LinkActionsContext';
import { RunPart, RunStatus } from '../messageList/runCard';
import type { ToolCallProcessRecord } from '../messageList/types';
import { MessagePlace } from './MessagePlace';
import { useMessageView } from './useMessageView';

/**
 * A message in the panel, whichever side of it the reader is on: a header
 * (who it is with, a line under it, a way into that thread), then the whole
 * text. The sender's tab and the receiver's tab differ only in what they say
 * in the header.
 */
export function AgentMessageFrame({ title, meta, onOpen, text, streaming = false }: {
  title: string;
  /** What stands under the title: the send's standing and place. */
  meta?: ReactNode;
  /** Opens the other thread; undefined where it cannot be opened. */
  onOpen: (() => void) | undefined;
  text: string;
  streaming?: boolean;
}) {
  const { t } = useTranslation();
  return (
    <div data-testid="agent-message-detail" className="flex min-w-0 flex-col gap-4">
      <header className="flex min-w-0 items-start gap-3">
        <Mail aria-hidden className="mt-0.5 h-4 w-4 shrink-0 text-(--color-text-primary)" />
        <div className="min-w-0 flex-1">
          <h2 className="text-[0.9375rem] font-medium leading-[1.3] text-(--color-text-primary) [overflow-wrap:anywhere]">
            {title}
          </h2>
          {meta && (
            <div className="mt-1 flex min-w-0 items-center gap-1.5 text-[0.78125rem] leading-[1.3] text-(--color-text-secondary)">
              {meta}
            </div>
          )}
        </div>
        {onOpen && (
          <button
            type="button"
            onClick={onOpen}
            className="tap-target inline-flex shrink-0 cursor-pointer items-center gap-1 rounded-md border border-(--color-border-default) px-2 py-1 text-xs font-medium text-(--color-text-secondary) outline-hidden transition-colors hover:bg-(--color-bg-hover) hover:text-(--color-text-primary) focus-visible:ring-2 focus-visible:ring-ring"
          >
            {t('chatView:chat.messageSlip.openConversation')}
            <ArrowUpRight aria-hidden className="h-3 w-3" />
          </button>
        )}
      </header>
      {text && <Markdown variant="chat" content={text} className="select-text text-sm" streaming={streaming} />}
    </div>
  );
}

/**
 * The panel body for a `message_agent` call: who it went to, how it stands
 * and where, a way into that thread, then the whole message. While the call
 * still writes its arguments, the text shows as far as it has arrived.
 */
export function AgentMessageDetail({ proc }: { proc: ToolCallProcessRecord }) {
  const { t } = useTranslation();
  // A share's reader cannot open the sharer's threads.
  const readOnly = !useLinkActions().threads;
  const { call, title, words, look, onOpen } = useMessageView(proc, readOnly, !proc.isInProgress);
  const hasPlace = call.home || !!call.workspaceName;

  return (
    <AgentMessageFrame
      title={t('chatView:chat.messageSlip.to', { title })}
      meta={(
        <>
          <RunStatus glyph={look.glyph} danger={look.danger} words={words} />
          {hasPlace && <RunPart><MessagePlace call={call} /></RunPart>}
        </>
      )}
      onOpen={onOpen}
      text={call.text.trim()}
      streaming={!!proc.isInProgress}
    />
  );
}
