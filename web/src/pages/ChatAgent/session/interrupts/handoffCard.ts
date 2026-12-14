import type { AnalystProposalState } from '@/types/chat';
import type { ActionRequest } from '@/types/sse';

/** Preserve the proposal separately from the thread it would continue. */
export function handoffCard(action: ActionRequest, interruptId?: string): AnalystProposalState {
  return {
    workspace_id: action.workspace_id,
    workspace_name: action.workspace_name,
    question: action.question ?? '',
    destination: action.thread_id ? action.thread_settings ?? null : undefined,
    report_back: action.report_back ?? true,
    model: action.model ?? null,
    effort: action.effort ?? null,
    interruptId,
    // Each card names its own call for backfill, even in a parallel batch.
    tool_call_id: action.tool_call_id,
    status: 'pending',
  };
}
