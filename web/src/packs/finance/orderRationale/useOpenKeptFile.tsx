import { useState, type ReactNode } from 'react';
import { AnimatePresence } from '@/lib/framer';
import { useIsMobile } from '@/hooks/useIsMobile';
import { useMessageActions } from '@/pages/ChatAgent/components/messageList/MessageActionsContext';
import { useWorkspaceId } from '@/pages/ChatAgent/contexts/WorkspaceContext';
import { KeptFileDialog } from './KeptFileDialog';
import { KEPT_FILE_TAB } from './keptFileTabName';
import type { KeptFile } from './keptFiles';

/**
 * Opens a card's file: in the chat's side panel, or over the page where there
 * is none (a phone, the market page's chat). `open` is absent on a share, whose
 * reader has no way to another person's files. `dialog` goes beside the card.
 */
export function useOpenKeptFile(): { open?: (kept: KeptFile) => void; dialog: ReactNode } {
  const { onOpenPackTab } = useMessageActions();
  const isMobile = useIsMobile();
  // A transcript mounted with no workspace is a share.
  const shared = useWorkspaceId() === null;
  const [shown, setShown] = useState<KeptFile | null>(null);
  if (shared) return { dialog: null };
  const beside = !isMobile && onOpenPackTab;
  return {
    open: beside ? (kept) => beside({ kind: 'pack', packKind: KEPT_FILE_TAB, ask: kept }) : setShown,
    dialog: (
      <AnimatePresence>
        {shown && (
          <KeptFileDialog kept={shown} onClose={() => setShown(null)} />
        )}
      </AnimatePresence>
    ),
  };
}
