import React, { useContext, useEffect } from 'react';
import { PresenceContext, usePresence } from '@/lib/framer';
import { Disclosure } from './Disclosure';

/**
 * A line of a list inside `AnimatePresence`: unfolds when it joins (not when
 * the list first draws), folds while not `shown`, and folds out before it is
 * removed.
 */
export function ListFold({ shown = true, children }: { shown?: boolean; children: React.ReactNode }): React.ReactElement {
  const [present, safeToRemove] = usePresence();
  const quietStart = useContext(PresenceContext)?.initial === false;
  // A line already folded away has nothing to close when it leaves.
  useEffect(() => {
    if (!present && !shown) safeToRemove?.();
  }, [present, shown, safeToRemove]);
  return (
    <Disclosure open={present && shown} appear={!quietStart} onClosed={present ? undefined : safeToRemove}>
      {children}
    </Disclosure>
  );
}
