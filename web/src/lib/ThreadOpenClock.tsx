import { useLayoutEffect, useState } from 'react';
import { useLocation, useNavigationType } from 'react-router';
import { onPageUnseenChange } from './pageVisibility';
import { firstRoute, nextRoute, pageHidden, routeStarted } from './threadOpenTiming';

// From the entry chunk, not the component: App mounts only once sign-in is
// settled, and a tab opened in the background may be shown before then.
function noteHidden(): void {
  if (document.hidden) pageHidden();
}
noteHidden();
// Nor does this chunk run first: a tab shown while it loaded was hidden before
// it could watch. Chromium keeps the record; other browsers have none.
if (performance.getEntriesByType?.('visibility-state').some((entry) => entry.name === 'hidden')) pageHidden();
onPageUnseenChange(noteHidden);

/**
 * Starts the clock of `lib/threadOpenTiming` at each navigation. Rendered
 * ahead of the routes and read during render, so the time a thread's view
 * takes to mount counts.
 */
export function ThreadOpenClock({ signedOut }: { signedOut: boolean }): null {
  const { pathname } = useLocation();
  const replaced = useNavigationType() === 'REPLACE';
  const shown = signedOut ? null : pathname;
  const [route, setRoute] = useState(() => firstRoute(shown));
  if (route.pathname !== shown) setRoute(nextRoute(shown, route, replaced));
  useLayoutEffect(() => routeStarted(route), [route]);
  return null;
}
