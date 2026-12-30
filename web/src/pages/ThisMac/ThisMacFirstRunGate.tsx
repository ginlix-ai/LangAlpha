/**
 * Holds the app behind the desktop app's first run until it has its answer.
 * The app under it (Home's warm-up and the welcome chat among it) mounts
 * only then, so nothing builds a cloud computer before the user says where
 * their agents work.
 */
import { Suspense, useState, type ReactNode } from 'react';

import PageLoading from '@/components/PageLoading/PageLoading';
import { StaleBuildBoundary } from '@/components/StaleBuildBoundary';
import { withCopy } from '@/i18n';
import { canAddThisMac } from '@/lib/desktop';
import { lazyWithMotion } from '@/lib/lazyWithMotion';

import { useComputerChoiceUnasked } from './computerChoiceGate';
import { setupUnderWay } from './setupUnderWay';

const ThisMacFirstRun = lazyWithMotion(withCopy(() => import('./ThisMacFirstRun'), ['computers']));

export function ThisMacFirstRunGate({ children }: { children: ReactNode }) {
  // A setup that waited for a restart carries on here, wherever it was begun.
  // Read as the app opens, since one kept later is still on the page that began it.
  const [carriesOn] = useState(() => canAddThisMac() && setupUnderWay() !== null);
  const unasked = useComputerChoiceUnasked() || carriesOn;
  // Once shown, the first run stays until it says it is over, answered or
  // with nothing to ask (this Mac is already a computer, or this server
  // cannot take it): it marks this Mac asked midway, and the page still has
  // its last step to show. Over is for the rest of the session.
  const [run, setRun] = useState<'idle' | 'showing' | 'over'>('idle');
  if (unasked && run === 'idle') setRun('showing');
  if (run === 'showing' || (unasked && run === 'idle')) {
    return (
      <Suspense fallback={<PageLoading />}>
        <StaleBuildBoundary>
          <ThisMacFirstRun onDone={() => setRun('over')} />
        </StaleBuildBoundary>
      </Suspense>
    );
  }
  return children;
}
