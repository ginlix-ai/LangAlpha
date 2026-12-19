import type { TFn } from '@/lib/elapsed';
import type { MessageProvenance } from '@/types/chat';

type AgentMessage = Extract<MessageProvenance, { kind: 'agent_message' }>;

/**
 * Who sent another thread's message, as its caption and the Status panel name
 * them: an automation by its name, an analyst by its workspace, the Chief of
 * Staff as Home.
 */
export function agentMessageSender(sender: Pick<AgentMessage, 'senderKind' | 'senderName' | 'workspaceName'>, t: TFn): string {
  const { senderKind, senderName, workspaceName } = sender;
  if (senderKind === 'automation') {
    return senderName ? t('chatView:chat.provenance.automationNamed', { name: senderName }) : t('chatView:chat.provenance.automation');
  }
  if (senderKind === 'home' || !workspaceName) return t('agents.home');
  return workspaceName;
}
