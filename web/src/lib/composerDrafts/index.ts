import { useSyncExternalStore } from 'react';
import { draftForRow, preview, subscribeDrafts, waitingDraft } from './store';

export {
  composerDraftsClearer,
  draftKeys,
  flushDrafts,
  forgetThreadDraft,
  holdDraftTiles,
  moveDraft,
  openDraft,
  readDraft,
  releaseDraftFiles,
  scheduleDraftSave,
} from './store';
export type { DraftContent, DraftFileMeta, DraftPostQuote } from './types';

const noSubscribe = () => () => {};

/** The start of the draft under `key` while no composer on screen shows it, for
 *  a list to point at; null when there is nothing to point at. */
export function useWaitingDraft(key: string | null): string | null {
  return useSyncExternalStore(key ? subscribeDrafts : noSubscribe, () => (key ? waitingDraft(key) : null));
}

/** A draft with its own row stays visible while the composer is open. */
export function useDraftPreview(key: string | null) {
  const row = useSyncExternalStore(key ? subscribeDrafts : noSubscribe, () => (key ? draftForRow(key) : null));
  const editing = row !== null && typeof row === 'object';
  return { editing, preview: editing ? preview(row.editing) : row };
}
