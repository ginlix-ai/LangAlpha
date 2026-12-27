import { useLayoutEffect, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { isTaskLive } from '../../session/subagents/subagentStatus';
import { isNearBottom, NEAR_BOTTOM_PX } from '../../utils/scrollHelpers';
import { SubagentTranscript } from '../chatView/SubagentTranscript';
import { useStreamFollow } from '../chatView/transcriptFollow';
import SubagentStatusBar from '../SubagentStatusBar';
import type { ChatSession } from './chatSession';
import type { FileTab } from './useFileTabs';
import { useTranscriptRead, type Conversation, type TranscriptReader } from './useTranscript';

export default function ChatTabBody({ tab, transcript }: {
  tab: Extract<FileTab, { kind: 'chat' }>;
  transcript: TranscriptReader | null;
}) {
  const { t } = useTranslation();
  const chat = useTranscriptRead(transcript, (reader) => reader.conversation(tab.chatId));
  // Reconnect can clear the card before replay supplies its replacement.
  // Unmount the reader so its cleanup sees the scroll box before it detaches.
  if (!chat) return (
    <div role="status" className="p-4 text-sm text-(--color-text-tertiary)">
      {chat === null ? t('common.loading') : t('chatView:chat.agentNotFound')}
    </div>
  );
  return <ChatReader chat={chat} session={tab.session} />;
}

function ChatReader({ chat, session }: { chat: Conversation; session: ChatSession }) {
  const { agent, threadId, navigation, sendInstruction, readRuns } = chat;
  const live = isTaskLive(agent);
  const [scroller, setScroller] = useState<HTMLDivElement | null>(null);
  const [content, setContent] = useState<HTMLDivElement | null>(null);
  // An empty transcript clamps a saved offset to zero and looks pinned to the end.
  const viewport = agent.messages.length ? scroller : null;
  useStreamFollow(viewport, content, { live, openAt: session.readPlace });
  useLayoutEffect(() => {
    if (!viewport) return;
    return () => session.savePlace(isNearBottom(viewport, NEAR_BOTTOM_PX) ? 'end' : viewport.scrollTop);
  }, [session, viewport]);

  return (
    <div className="flex h-full min-w-0 flex-col" data-panel-chat={agent.id}>
      <div ref={setScroller} className="min-h-0 flex-1 overflow-auto overscroll-contain [scrollbar-gutter:stable_both-edges]">
        <div ref={setContent} className="mx-auto w-full max-w-3xl p-4">
          <SubagentTranscript agent={agent} threadId={threadId} navigation={navigation} live={live} readRuns={readRuns} />
        </div>
      </div>
      <div className="mx-auto max-h-[50%] w-full max-w-3xl overflow-auto p-3">
        <SubagentStatusBar
          agent={agent}
          model={agent.model}
          initialDraft={session.readDraft()}
          onDraftChange={session.saveDraft}
          onSendInstruction={threadId && sendInstruction ? (text) => sendInstruction(text, agent.id) : undefined}
        />
      </div>
    </div>
  );
}
