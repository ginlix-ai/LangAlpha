import type { TFn } from '@/lib/elapsed';
import type { MessageProvenance } from '@/types/chat';

type AgentMessage = Extract<MessageProvenance, { kind: 'agent_message' }>;

/**
 * Who sent another thread's message, as its caption and the Status panel name
 * them: a bot by its name, an automation by its name, an analyst by its
 * workspace, the Chief of Staff as Home. `bot` is the sending bot as the
 * caller found it (`messageBotOf`, which also finds one on a message from
 * before messages named it).
 */
export function agentMessageSender(
  sender: Pick<AgentMessage, 'senderKind' | 'senderName' | 'workspaceName'>,
  t: TFn,
  bot?: { name: string } | null,
): string {
  const { senderKind, senderName, workspaceName } = sender;
  if (bot?.name) return bot.name;
  if (senderKind === 'automation') {
    return senderName ? t('chatView:chat.provenance.automationNamed', { name: senderName }) : t('chatView:chat.provenance.automation');
  }
  if (senderKind === 'home' || !workspaceName) return t('agents.home');
  return workspaceName;
}
