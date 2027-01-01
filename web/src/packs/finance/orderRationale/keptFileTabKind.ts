import { FileText } from 'lucide-react';
import type { PackTabKind } from '@/packs/slots/filePanel';
import { keptFileId, type KeptFile } from './keptFiles';

/**
 * A kept file in the chat's side panel, asked for by the card that shows it.
 * The tab ends with the page: the card is what says which order it came from.
 */
export const keptFileTabKind: PackTabKind<KeptFile, KeptFile> = {
  ephemeral: true,
  parse: () => null,
  store: () => ({}),
  id: keptFileId,
  viewOf: keptFileId,
  open: ({ by, file }) => ({ by, file }),
  label: ({ file }) => ({ name: file.name, detail: null }),
  icon: FileText,
};
