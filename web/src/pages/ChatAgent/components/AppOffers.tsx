import type { ReactNode } from 'react';
import type { AppAction, AppView } from '@/packs/slots/filePanel';
import type { OfferedFaces } from './appActions';

function offer(
  actions: readonly AppAction[],
  at: number,
  app: AppView,
  offered: readonly OfferedFaces[],
  draw: (offered: readonly OfferedFaces[]) => ReactNode,
): ReactNode {
  if (at === actions.length) return draw(offered);
  const { key, Offer } = actions[at];
  return <Offer app={app}>{(faces) => offer(actions, at + 1, app, [...offered, { key, ...faces }], draw)}</Offer>;
}

/**
 * What a surface showing a running app draws, inside every action's offer so
 * each is mounted as long as the surface is, handed the faces of all of them.
 */
export function AppOffers({ actions, app, children }: {
  actions: readonly AppAction[];
  app: AppView;
  children: (offered: readonly OfferedFaces[]) => ReactNode;
}): ReactNode {
  return offer(actions, 0, app, [], children);
}
