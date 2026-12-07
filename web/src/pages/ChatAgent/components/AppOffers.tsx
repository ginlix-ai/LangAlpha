import type { ReactNode } from 'react';
import { useServerPacks } from '@/hooks/useServerPacks';
import type { AppAction, AppView } from '@/packs/slots/filePanel';
import type { OfferedFaces, PackAppAction } from './appActions';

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
 * What a surface showing a running app draws, inside the offer of every
 * action of a pack the server runs, so each is mounted as long as the surface
 * is, handed the faces of all of them.
 */
export function AppOffers({ actions, app, children }: {
  actions: readonly PackAppAction[];
  app: AppView;
  children: (offered: readonly OfferedFaces[]) => ReactNode;
}): ReactNode {
  const packs = useServerPacks();
  return offer(actions.filter(({ pack }) => packs.has(pack)), 0, app, [], children);
}
