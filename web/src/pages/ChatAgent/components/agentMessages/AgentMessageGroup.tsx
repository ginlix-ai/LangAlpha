import { useTranslation } from 'react-i18next';
import { Mail } from 'lucide-react';
import { BotAvatar } from '../bots/BotAvatar';
import { RunPart, RunStatus } from '../messageList/runCard';
import type { ToolCallProcessRecord } from '../messageList/types';
import { AgentMessageFold, OpenThreadLink } from './AgentMessageFold';
import { AgentMessageLine } from './AgentMessageLine';
import { readMessageCall } from './messageCall';
import { hasMessagePlace } from './messageBot';
import { MessagePlace } from './MessagePlace';
import { plainPreview } from './messageText';
import { useMessageView } from './useMessageView';

/** One send of a group, as a line: its first words and how it stands. A click
 *  shows the whole message in the panel, as the slip's row does. */
function SentMessageLine({ proc, readOnly, settled, onOpenDetail }: {
  proc: ToolCallProcessRecord;
  readOnly: boolean;
  settled: boolean;
  onOpenDetail?: (toolCallId: string) => void;
}) {
  const { t } = useTranslation();
  const { call, words, look } = useMessageView(proc, readOnly, settled);
  const callId = proc.toolCall?.id;
  return (
    <AgentMessageLine
      entry={{
        id: callId ?? '',
        preview: plainPreview(call.text) || t('chatView:chat.messageSlip.aMessage'),
        status: { glyph: look.glyph, danger: look.danger, words },
        onOpen: onOpenDetail && callId ? () => onOpenDetail(callId) : undefined,
        state: call.status,
      }}
    />
  );
}

/** The conversation a run of a group's sends went to, over them: its name,
 *  where it is, how many went, and the way in. */
function RecipientHeading({ procs, readOnly, settled }: {
  procs: readonly ToolCallProcessRecord[];
  readOnly: boolean;
  settled: boolean;
}) {
  const { t } = useTranslation();
  const lead = Math.max(0, procs.map(readMessageCall).findIndex((c) => c.opens));
  const { call, bot, title, onOpen } = useMessageView(procs[lead], readOnly, settled);
  const hasPlace = hasMessagePlace(call, bot);
  return (
    <div className="flex min-h-[26px] min-w-0 items-center gap-1.5 px-1 pt-1 text-[0.78125rem] text-(--color-text-secondary)">
      <span className="min-w-[4rem] shrink truncate font-medium text-(--color-text-primary)" title={title}>{title}</span>
      {hasPlace && <span className="flex min-w-0 shrink items-center gap-1.5 overflow-hidden"><RunPart><MessagePlace call={call} bot={bot} /></RunPart></span>}
      <span className="shrink-0 whitespace-nowrap">{'· '}{t('chatView:chat.messageSlip.messageCount', { count: procs.length })}</span>
      {onOpen && <OpenThreadLink onOpen={onOpen} className="ml-auto" />}
    </div>
  );
}

/** A group's sends by the conversation each went to, in the order each was
 *  first written to; a send that named no conversation stands on its own. */
function byRecipient(procs: readonly ToolCallProcessRecord[]): ToolCallProcessRecord[][] {
  const runs = new Map<string, ToolCallProcessRecord[]>();
  procs.forEach((proc, i) => {
    const key = readMessageCall(proc).threadId ?? `none-${i}`;
    const run = runs.get(key);
    if (run) run.push(proc);
    else runs.set(key, [proc]);
  });
  return [...runs.values()];
}

/**
 * Sends made back to back, as one fold: how many, to how many agents, and
 * when they all went to one, its conversation and the way in. Opened, one
 * line each, under the conversation it went to when they went to several.
 */
export function AgentMessageGroup({ procs, readOnly = false, isStreaming = false, onOpenDetail }: {
  procs: readonly ToolCallProcessRecord[];
  readOnly?: boolean;
  isStreaming?: boolean;
  onOpenDetail?: (toolCallId: string) => void;
}) {
  const { t } = useTranslation();
  const calls = procs.map(readMessageCall);
  const threads = new Set(calls.map((c, i) => c.threadId ?? `none-${i}`));
  const oneThread = threads.size === 1;
  // The one view that names the thread: the first send that can be opened.
  const lead = Math.max(0, calls.findIndex((c) => c.opens));
  const view = useMessageView(procs[lead], readOnly, !isStreaming);
  const unsent = calls.filter((c) => c.status === 'not_sent').length;
  const sending = calls.some((c) => c.status === 'sending');
  const hasPlace = oneThread && hasMessagePlace(view.call, view.bot);
  // Sends all to one bot lead with its face, as a lone one's slip does.
  const bot = oneThread ? view.bot : null;
  const settled = !isStreaming;
  // The label counts what went, and the agents it went to; a group none of
  // whose sends went says that alone.
  const went = calls.filter((c) => c.status !== 'not_sent');
  const reached = new Set(went.map((c, i) => c.threadId ?? `none-${i}`)).size;
  const label = went.length === 0
    ? t('chatView:chat.messageSlip.groupAllNotSent', { count: procs.length })
    : reached === 1
      ? t('chatView:chat.messageSlip.groupToOneAgent', { count: went.length })
      : t('chatView:chat.messageSlip.groupToAgents', { count: went.length, agents: reached });

  return (
    <AgentMessageFold
      testId="agent-message-group"
      lead={bot ? <BotAvatar name={bot.name} look={bot.look} size={20} /> : <Mail className="h-[14px] w-[14px]" />}
      label={label}
      unsent={unsent > 0 && went.length > 0 ? t('chatView:chat.messageSlip.groupNotSent', { count: unsent }) : undefined}
      meta={sending || oneThread ? (
        <>
          {sending && <span className="flex shrink-0 items-center"><RunStatus glyph="live" words={t('chatView:chat.messageSlip.sending')} /></span>}
          {oneThread && <RunPart><span className="min-w-[3rem] shrink truncate" title={view.title}>{view.title}</span></RunPart>}
          {hasPlace && <span className="flex min-w-0 items-center gap-1.5"><RunPart><MessagePlace call={view.call} bot={view.bot} /></RunPart></span>}
        </>
      ) : undefined}
      onOpenThread={oneThread ? view.onOpen : undefined}
    >
      {(oneThread ? [procs] : byRecipient(procs)).map((run) => (
        <div key={run[0].toolCall?.id ?? run.length} className="min-w-0">
          {!oneThread && <RecipientHeading procs={run} readOnly={readOnly} settled={settled} />}
          {run.map((proc, i) => (
            <SentMessageLine key={proc.toolCall?.id ?? i} proc={proc} readOnly={readOnly} settled={settled} onOpenDetail={onOpenDetail} />
          ))}
        </div>
      ))}
    </AgentMessageFold>
  );
}
