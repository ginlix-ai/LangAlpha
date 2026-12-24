import { useMemo, type ReactNode } from 'react';
import { BOTS_FEATURE } from '@/hooks/useBots';
import { useFeatureEnabled } from '@/hooks/useFeatures';
import { BotsSection } from './bots/BotsSection';

/**
 * What leads the workspace tree's scroll, in the sidebar as in the phone's
 * drawer: the Bots section with bots on, then the host's Workspaces header,
 * so every section scrolls as one list. One node while its inputs hold, since
 * the tree that takes it is memoized.
 */
export function useNavLead(header: ReactNode, currentThreadId: string | null, onPicked?: () => void): ReactNode {
  const botsOn = useFeatureEnabled(BOTS_FEATURE);
  return useMemo(() => (
    <>
      {botsOn && <BotsSection currentThreadId={currentThreadId} onPicked={onPicked} />}
      {header}
    </>
  ), [botsOn, header, currentThreadId, onPicked]);
}
