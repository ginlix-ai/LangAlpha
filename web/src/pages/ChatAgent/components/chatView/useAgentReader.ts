import { useCallback, useMemo } from 'react';
import { useTranslation } from 'react-i18next';
import type { UseCardStateResult } from '../../hooks/useCardState';
import type { SubagentHistorySnapshot } from '../../session/subagents/historyStore';
import { countToolCalls } from '../../session/subagents/subagentMetrics';
import { shouldReadTaskReplay } from '../../session/subagents/subagentStatus';
import { latestRun, type TaskRun } from '../../session/subagents/taskRuns';
import { taskIdFromAgentId } from '../../utils/agentId';
import { ZERO_USAGE } from '../../utils/tokenUsage';
import type { AgentInfo, SubagentMessage } from './types';

/** Read only the task being shown. Cards and replay entries are replaced
 * independently, so another task streaming leaves this snapshot intact. */
export function useAgentReader(
  cards: UseCardStateResult['cards'],
  history: SubagentHistorySnapshot['entries'],
  runsOf: (id: string) => readonly TaskRun[],
) {
  const { t } = useTranslation();
  const worker = t('chatView:chat.worker');
  const project = useMemo(() => createAgentProjector(worker), [worker]);
  return useCallback((id: string) => project(
    id, cards[`subagent-${id}`]?.subagentData, history?.[id], latestRun(runsOf?.(id) ?? [])?.model,
  ), [cards, history, runsOf, project]);
}

type CardData = UseCardStateResult['cards'][string]['subagentData'];
type HistoryEntry = SubagentHistorySnapshot['entries'][string];

function createAgentProjector(worker: string) {
  const cache = new WeakMap<object, { source: object; agent: AgentInfo }>();
  return (id: string, card: CardData, entry: HistoryEntry | undefined, model: AgentInfo['model']) => {
    // A close and the replay it describes can arrive in either order.
    // Invalidate on a new card or a new source of transcript content.
    const source = entry && shouldReadTaskReplay(card) ? entry : card;
    if (!source) return undefined;
    const key = card ?? source;
    const kept = cache.get(key);
    if (kept?.source === source && kept.agent.model === model) return kept.agent;
    const taskId = taskIdFromAgentId(id);
    const messages = (source.messages ?? []) as SubagentMessage[];
    const sameOutcome = !card || card.status === source.status;
    const errorType = card?.errorType ?? (sameOutcome ? source.errorType : undefined);
    const agent: AgentInfo = {
      id, model, messages,
      name: card?.displayId || (taskId ? `Task-${taskId}` : worker),
      taskId: source.taskId || card?.agentId || id,
      description: typeof source.description === 'string' ? source.description : '',
      prompt: source.prompt || '',
      type: source.type || 'general-purpose',
      status: card?.status || source.status || 'initializing',
      error: card?.error ?? (sameOutcome ? source.error : undefined),
      errorType: typeof errorType === 'string' ? errorType : undefined,
      toolCalls: countToolCalls(messages),
      tokenUsage: source.tokenUsage ?? ZERO_USAGE,
      currentTool: card?.currentTool ?? source.currentTool ?? '',
      isActive: !!card && card.isActive !== false,
      ownerTaskId: source.ownerTaskId ?? card?.ownerTaskId,
      workflowRun: card?.workflowRun ?? source.workflowRun,
    };
    cache.set(key, { source, agent });
    return agent;
  };
}
