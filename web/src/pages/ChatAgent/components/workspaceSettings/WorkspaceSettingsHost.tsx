import { lazy, Suspense } from 'react';
import { withCopy } from '@/i18n';
import { AnimatePresence } from '@/lib/framer';
import { OverlayPortal } from '@/components/ui/overlay-portal';

const WorkspaceSettings = lazy(
  withCopy(
    async () => ({ default: (await import('./WorkspaceSettings')).WorkspaceSettings }),
    ['mcp', 'plugins', 'vault'],
  ),
);

/** Workspace settings over the page that opened it, loaded when it first is. */
export function WorkspaceSettingsHost({
  open,
  workspaceId,
  workspaceName,
  onClose,
}: {
  open: boolean;
  workspaceId: string;
  workspaceName: string;
  onClose: () => void;
}) {
  return (
    <OverlayPortal>
      <Suspense fallback={null}>
        <AnimatePresence>
          {open && (
            <WorkspaceSettings
              key={workspaceId}
              workspaceId={workspaceId}
              workspaceName={workspaceName}
              onClose={onClose}
            />
          )}
        </AnimatePresence>
      </Suspense>
    </OverlayPortal>
  );
}
