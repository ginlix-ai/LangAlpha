import filePanelParts from 'virtual:packs/filePanel';
import { mergeSlot } from '@/packs/merge';
import type { PageAction } from '@/packs/slots/filePanel';
import { packAppActions } from '../appActions';

/** What the packs offer on a framed page, in pack order. */
export const PAGE_ACTIONS: readonly PageAction[] = mergeSlot(
  'file panel page actions',
  [],
  filePanelParts.flatMap(({ pack, part }) => (part.pageActions ?? []).map((entry) => ({ pack, place: 'end' as const, entry }))),
  (action) => action.key,
);

/** What the packs offer on a running app in the panel, in pack order. */
export const APP_ACTIONS = packAppActions('file panel app actions', filePanelParts);
