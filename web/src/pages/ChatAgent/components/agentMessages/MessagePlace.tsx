import { useTranslation } from 'react-i18next';
import { House } from 'lucide-react';
import { WorkspaceName } from '../analystHandoff/HandoffParts';
import type { MessageCall } from './messageCall';

/** Where the target lives: Home, or its workspace; nothing when unknown. */
export function MessagePlace({ call }: { call: MessageCall }) {
  const { t } = useTranslation();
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
