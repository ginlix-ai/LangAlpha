import { useMemo, type ReactNode } from 'react';
import { BOTS_FEATURE } from '@/hooks/useBots';
import { useFeatureEnabled } from '@/hooks/useFeatures';
import { BotsSection } from './BotsSection';

/**
 * What leads the workspace tree's scroll with bots on, in the sidebar as in
 * the phone's drawer: the Bots section, then the host's Workspaces header,
 * so every bot and every workspace scroll as one list. Undefined with bots
 * off. One node while its inputs hold, since the tree that takes it is
 * memoized.
 */
export function useBotsLead(header: ReactNode, currentThreadId: string | null, onPicked?: () => void): ReactNode {
  const on = useFeatureEnabled(BOTS_FEATURE);
  return useMemo(() => (on ? (
    <>
      <BotsSection currentThreadId={currentThreadId} onPicked={onPicked} />
      {header}
    </>
  ) : undefined), [on, header, currentThreadId, onPicked]);
}
