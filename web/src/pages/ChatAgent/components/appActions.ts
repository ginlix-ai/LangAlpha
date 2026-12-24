import { createElement, Fragment, type ReactNode } from 'react';
import { mergeSlot } from '@/packs/merge';
import type { AppAction, AppActionFaces } from '@/packs/slots/filePanel';

/** An app action with the pack that adds it. */
export type PackAppAction = AppAction & { pack: string };

/** Every pack's actions for one surface, in pack order; a key two packs use is refused at module init. */
export function packAppActions(
  table: string,
  parts: readonly { pack: string; part: { appActions?: readonly AppAction[] } }[],
): readonly PackAppAction[] {
  const placed = parts.flatMap(({ pack, part }) => (part.appActions ?? []).map((entry) => ({ pack, place: 'end' as const, entry: { ...entry, pack } })));
  return mergeSlot(table, [], placed, (action) => action.key);
}

/** One action's faces, keyed by the action. */
export interface OfferedFaces extends AppActionFaces {
  key: string;
}

/** One face of each offered action, in order. */
export function facesOf(offered: readonly OfferedFaces[], face: keyof AppActionFaces): ReactNode[] {
  return offered.map((faces) => createElement(Fragment, { key: faces.key }, faces[face]));
}
