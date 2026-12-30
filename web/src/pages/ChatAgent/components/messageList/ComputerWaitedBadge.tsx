/** Under a message that waited for its computer: how long, so an answer that
 *  came hours after its question explains itself. */
import { useTranslation } from 'react-i18next';
import { Clock } from 'lucide-react';

import { useWorkspace } from '@/hooks/useWorkspace';
import { formatRunLength } from '@/lib/elapsed';

import { useWorkspaceId } from '../../contexts/WorkspaceContext';
import { useComputer } from '../../hooks/useComputers';
import type { Waited } from '../../session/computerWait';
import { waitText } from '../../utils/computerAway';

export function ComputerWaitedBadge({ waited }: { waited: Waited }) {
  const { t } = useTranslation();
  const { data: workspace } = useWorkspace(useWorkspaceId());
  const { data: computer } = useComputer(waited.computerId ?? workspace?.computer_id ?? null);
  return (
    <div className="inline-flex items-center gap-1.5 self-end text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
      <Clock aria-hidden="true" className="h-3.5 w-3.5 shrink-0" />
      <span>{waitText(t, 'waited', undefined, computer, null, { duration: formatRunLength(waited.ms, t) })}</span>
    </div>
  );
}
