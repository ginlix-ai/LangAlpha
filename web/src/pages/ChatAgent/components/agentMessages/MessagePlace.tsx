import { useTranslation } from 'react-i18next';
import { House } from 'lucide-react';
import { WorkspaceName } from '../analystHandoff/HandoffParts';
import type { MessageBot } from './messageBot';
import type { MessageCall } from './messageCall';

/**
 * Where the target lives: a bot by its `@handle`, which is how an agent
 * reaches it, else Home or its workspace; nothing when unknown
 * (`hasMessagePlace`).
 */
export function MessagePlace({ call, bot }: { call: MessageCall; bot: MessageBot | null }) {
  const { t } = useTranslation();
  if (bot) {
    return bot.handle ? <span className="min-w-0 truncate font-mono text-xs text-(--color-text-secondary)">@{bot.handle}</span> : null;
  }
  if (call.home) {
    return (
      <span className="inline-flex min-w-0 items-center gap-[5px]">
        <House aria-hidden className="h-3 w-3 shrink-0" />
        <span className="truncate">{t('agents.home')}</span>
      </span>
    );
  }
  return call.workspaceName ? <WorkspaceName name={call.workspaceName} /> : null;
}
