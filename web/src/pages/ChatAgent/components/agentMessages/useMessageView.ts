import { useEffect, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useQuery } from '@tanstack/react-query';
import { isLatestOpen, takeOpenTicket, useOpenLinkedThread } from '../../hooks/useOpenLinkedThread';
import { queryKeys } from '@/lib/queryKeys';
import { getAgentMessageLiveness } from '../../utils/api';
import { threadDetailQuery } from '../../utils/threadQueries';
import type { RunGlyphKind } from '../messageList/runCard';
import { useBots } from '@/hooks/useBots';
import { messageBotOf, type MessageBot } from './messageBot';
import { readMessageCall, type MessageCall, type MessageCallRecord, type MessageCallStatus } from './messageCall';

/** What a sent message looks like by its standing, for the slip and the tab. */
export const STATUS_LOOK: Record<MessageCallStatus, { glyph: RunGlyphKind; danger: boolean }> = {
  sending: { glyph: 'live', danger: false },
  sent: { glyph: 'done', danger: false },
  not_sent: { glyph: 'alert', danger: true },
};

/** Reads of a message's standing after a live turn ends, a few seconds apart,
 *  since the server settles "sent as the report" just after that turn. */
const REPORT_READS = 3;
const REPORT_READ_GAP_MS = 4000;
const SENT_STALE_MS = 60_000;

/**
 * How a sent message stands at its receiver: whether it closed the
 * report-back of the work its thread was handed (`asReport`), and the turn of
 * that thread that holds it (`turn`, null until delivered). A slip from
 * history reads it once; one that appeared in a live turn reads it after the
 * turn ends, again until the server says so or the reads run out. `readTurn`
 * is the turn as of now: a recent answer, or one more read.
 */
function useSentMessage(messageId: string | null, settled: boolean) {
  const [mountedLive] = useState(!settled);
  const { data, dataUpdatedAt, refetch } = useQuery({
    queryKey: queryKeys.agentMessages.status(messageId ?? ''),
    queryFn: () => getAgentMessageLiveness(messageId!),
    enabled: !!messageId && settled,
    // Open waits on this read, which already gives up after 5s; a retry
    // would double the wait for an answer Open can do without.
    retry: false,
    // A closing message becomes the report only once the receiver's turn
    // ends, which can outlast the reads below: until it is, a later look
    // (the slip drawn again, the window focused) reads it once more.
    staleTime: (query) => (query.state.data?.as_report ? Infinity : SENT_STALE_MS),
    refetchInterval: (query) =>
      mountedLive
      && !query.state.data?.as_report
      // A failed read counts too, so a server that keeps failing is asked a
      // few times, not for as long as the view is open.
      && query.state.dataUpdateCount + query.state.errorUpdateCount < REPORT_READS
        ? REPORT_READ_GAP_MS
        : false,
  });
  // A turn read a while ago may name a turn an edit of that thread has since
  // removed and a later send reused, so only a recent answer is taken as it
  // is; an older one, or none, is read again, and a failed read opens the
  // thread at its end rather than at a turn it cannot vouch for.
  const readTurn = async (): Promise<number | undefined> => {
    if (data?.turn_index != null && Date.now() - dataUpdatedAt < SENT_STALE_MS) return data.turn_index;
    if (!messageId) return undefined;
    try {
      const read = await refetch();
      return read.isError ? undefined : read.data?.turn_index ?? undefined;
    } catch {
      return undefined;
    }
  };
  return { asReport: data?.as_report === true, readTurn };
}

export interface MessageView {
  call: MessageCall;
  /** The bot whose conversation it went to; null for any other thread. */
  bot: MessageBot | null;
  /** Who it went to: a bot by its name, else the title the server read when
   *  it sent, else the thread's own record, else a conversation, which is all
   *  a share has. */
  title: string;
  /** The standing in words: Sending…, Sent, Sent as the report, Not sent: why. */
  words: string;
  look: { glyph: RunGlyphKind; danger: boolean };
  /** Opens the thread it went to, at the turn that holds the message when it
   *  has one; undefined when it cannot be opened (not
   *  sent, a share, or no thread). */
  onOpen: (() => void) | undefined;
}

/** What the slip and the message's tab both say of a `message_agent` call. */
export function useMessageView(proc: MessageCallRecord, readOnly: boolean, settled: boolean): MessageView {
  const { t } = useTranslation();
  const call = readMessageCall(proc);
  const { asReport, readTurn } = useSentMessage(readOnly ? null : call.messageId, settled);
  const openThread = useOpenLinkedThread();
  const { data: bots } = useBots({ read: !readOnly });
  const bot = messageBotOf(bots, call.threadId, call.bot);
  const lookup = !readOnly && !bot && !call.title && call.opens;
  const { data: thread } = useQuery({ ...threadDetailQuery(call.threadId ?? ''), enabled: lookup && !!call.threadId });
  const title = bot?.name ?? call.title ?? (lookup ? thread?.title : null) ?? t('chatView:chat.messageSlip.aConversation');
  // Each open takes a ticket from the counter every thread link shares; one
  // whose read lands after a later open of any of them, or after its view
  // unmounted, is dropped, so the last click is the one that opens (and the
  // one a leave prompt asks about).
  const mountedRef = useRef(true);
  useEffect(() => {
    mountedRef.current = true;
    return () => { mountedRef.current = false; };
  }, []);
  const onOpen = !readOnly && call.opens && call.threadId
    ? async () => {
        const ticket = takeOpenTicket();
        // At the message itself once it is delivered; at the thread's end
        // while it is not, or when it cannot be read.
        const turn = await readTurn();
        if (!isLatestOpen(ticket) || !mountedRef.current) return;
        openThread(call.threadId!, undefined, turn);
      }
    : undefined;
  const words = call.status === 'sending'
    ? t('chatView:chat.messageSlip.sending')
    : call.status === 'sent'
      ? t(asReport ? 'chatView:chat.messageSlip.sentAsReport' : 'chatView:chat.messageSlip.sent')
      : call.reason
        ? t('chatView:chat.messageSlip.notSentReason', { reason: t(`chatView:chat.messageSlip.reasons.${call.reason}`) })
        : t('chatView:chat.messageSlip.notSent');
  return { call, bot, title, words, look: STATUS_LOOK[call.status], onOpen };
}
