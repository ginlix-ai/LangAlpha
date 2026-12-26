import { useMemo } from 'react';
import { DispatchStatusProvider } from '../../hooks/useAnalystDispatchStatus';
import { MAIN_AGENT_PROVENANCE } from '../../session/provenance';
import { taskIdFromAgentId } from '../../utils/agentId';
import { sendSubagentMessageNow } from '../../utils/api';
import Markdown from '../Markdown';
import MessageList, { normalizeSubagentText } from '../MessageList';
import { MessageActionsProvider, type MessageActions } from '../messageList/MessageActionsContext';
import { UserBubble } from '../messageList/UserBubble';
import { SubagentLane } from './SubagentLane';
import { DeferredRunsStatus } from './DeferredRunsStatus';
import { useDeferredRuns } from './useDeferredRuns';
import type { AgentInfo, MessageRecord } from './types';

/** The same task transcript in the workspace panel and on a task route. */
export function SubagentTranscript({ agent, threadId, navigation, live, readRuns }: {
  agent: AgentInfo;
  threadId?: string;
  navigation: MessageActions;
  live: boolean;
  readRuns: (agentId: string) => Promise<unknown>;
}) {
  const earlier = useDeferredRuns(agent.id, agent.deferred, readRuns);
  const taskId = taskIdFromAgentId(agent.id);
  const actions = useMemo<MessageActions>(() => ({
    ...navigation,
    onToolCallDetailClick: navigation.onToolCallDetailClick
      ? (id) => navigation.onToolCallDetailClick?.(id, agent.id)
      : undefined,
    onSendNow: async (inputId) => !!threadId && !!taskId && sendSubagentMessageNow(threadId, taskId, inputId),
  }), [navigation, threadId, taskId, agent.id]);

  return (
    <div className="w-full max-w-3xl space-y-2.5">
      {/* Task description as header */}
      {agent.description && (
        <div style={{ color: 'var(--color-text-secondary)', fontSize: '0.8125rem', fontWeight: 500 }}>
          {agent.description}
        </div>
      )}
      {/* The prompt as a user bubble, the one the transcript draws.
          Only until the transcript's own epoch-opening user bubble
          arrives: new task streams open with the run's instruction as
          a user_message, so rendering both would duplicate it. Legacy
          tasks (no opener) keep the static bubble. */}
      {agent.prompt && agent.messages?.[0]?.role !== 'user' && (
        <div className="flex justify-end">
          <UserBubble provenance={MAIN_AGENT_PROVENANCE} className="max-w-[80%]">
            <Markdown
              variant="chat"
              content={normalizeSubagentText(agent.prompt)}
              className="text-sm leading-relaxed"
            />
          </UserBubble>
        </div>
      )}
      {/* The runs replay left out, which land above whatever is here. */}
      <DeferredRunsStatus runs={earlier} />
      {/* Messages — reuse MessageList */}
      {(agent.messages?.length ?? 0) > 0 && (
        <div style={{ borderTop: '0.5px solid var(--color-border-muted)', paddingTop: '8px' }}>
          <MessageActionsProvider actions={actions}>
            {/* Keyed per agent: which folds are open is one
                transcript's state, and every subagent numbers
                its turns from 0. Its lane reads as a thread even in a
                bot's conversation (SubagentLane). */}
            <DispatchStatusProvider key={agent.id}><SubagentLane lane={agent.id}>
              <MessageList
                messages={agent.messages as MessageRecord[]}
                isSubagentView={true}
                isLoading={live}
              />
            </SubagentLane></DispatchStatusProvider>
          </MessageActionsProvider>
        </div>
      )}
    </div>
  );
}
