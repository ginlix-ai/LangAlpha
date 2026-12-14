import type { ReactNode } from 'react';
import { TranscriptDisplayContext, useTranscriptDisplay } from '@/lib/transcriptDisplay';
import { AgentLaneContext } from '../commands/threadCommandsContext';

/**
 * A subagent's transcript inside a chat: its lane, for the lookups keyed by
 * call, and the chat's display without a bot's look, since a subagent's tab
 * reads as a thread even inside a bot's conversation. The one place that
 * decides it, so nothing under it checks which lane it is in.
 */
export function SubagentLane({ lane, children }: { lane: string; children: ReactNode }) {
  const display = useTranscriptDisplay();
  return (
    <AgentLaneContext value={lane}>
      <TranscriptDisplayContext value={display.bot ? { ...display, bot: null } : display}>
        {children}
      </TranscriptDisplayContext>
    </AgentLaneContext>
  );
}
