/**
 * The card state an interrupt's action request projects to. Shared by the live
 * and history paths so one wire payload cannot render two different cards.
 */

import type {
  QuestionProposalState, SecretaryActionProposalState, UserQuestionState, WorkspaceProposalState,
} from '@/types/chat';
import type { ActionRequest } from '@/types/sse';

export function userQuestionCard(request: ActionRequest, interruptId?: string): UserQuestionState {
  return {
    question: request.question,
    options: request.options || [],
    allow_multiple: request.allow_multiple || false,
    interruptId,
    status: 'pending',
    answer: null,
  };
}

export function workspaceCard(request: ActionRequest, interruptId?: string): WorkspaceProposalState {
  return {
    workspace_name: request.workspace_name,
    workspace_description: request.workspace_description,
    interruptId,
    status: 'pending',
  };
}

export function startQuestionCard(request: ActionRequest, interruptId?: string): QuestionProposalState {
  return { workspace_id: request.workspace_id, question: request.question, interruptId, status: 'pending' };
}

export function secretaryActionCard(
  actionType: SecretaryActionProposalState['actionType'],
  request: ActionRequest,
  interruptId?: string,
): SecretaryActionProposalState {
  return {
    actionType,
    workspace_id: request.workspace_id,
    workspace_name: request.workspace_name,
    thread_id: request.thread_id,
    interruptId,
    status: 'pending',
  };
}
