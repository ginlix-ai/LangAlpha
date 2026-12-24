/**
 * A turn file's menu, the same in a regular thread's deck
 * (`messageList/TurnFileCards`) and a bot's attachment (`BotFileAttachment`).
 */
import { useTranslation } from 'react-i18next';
import { Download, Link2, PanelRight } from 'lucide-react';
import { DropdownMenuItem } from '@/components/ui/dropdown-menu';
import type { OpenFileHandler } from '../../utils/fileLocation';
import { cardDownloadKey, downloadLabel, useDownloadState } from '../../utils/downloadNotice';
import type { TurnFile } from '../../utils/turnFiles';
import { useMessageActions } from '../messageList/MessageActionsContext';

/** Its own component so each file can read whether its save is running. */
function DownloadItem({ file, onDownloadFile }: {
  file: TurnFile;
  onDownloadFile: (path: string, workspaceId?: string) => void;
}) {
  const { t } = useTranslation();
  const { downloadKeyFor } = useMessageActions();
  const key = downloadKeyFor
    ? downloadKeyFor(file.path, file.workspaceId)
    : cardDownloadKey(file.workspaceId, file.path);
  const state = useDownloadState(key);
  return (
    <DropdownMenuItem onSelect={() => onDownloadFile(file.path, file.workspaceId)} disabled={state !== 'idle'}>
      <Download className="h-3.5 w-3.5" />
      {downloadLabel(state, t('chatView:chat.turnFiles.download'), t)}
    </DropdownMenuItem>
  );
}

/**
 * A file's menu: open, open pinned, download where the host can, and publish
 * where someone can (not in a shared chat). `onPublishing` hears the Publish
 * dialog open and close.
 */
export function TurnFileMenuItems({ file, onOpenFile, onDownloadFile, onPublishing }: {
  file: TurnFile;
  onOpenFile: OpenFileHandler;
  onDownloadFile?: (path: string, workspaceId?: string) => void;
  onPublishing?: (open: boolean) => void;
}) {
  const { t } = useTranslation();
  const { onPublishFile } = useMessageActions();
  return (
    <>
      <DropdownMenuItem onSelect={() => onOpenFile(file.path, file.workspaceId, file.location)}>
        <PanelRight className="h-3.5 w-3.5" />
        {t('chatView:chat.turnFiles.open')}
      </DropdownMenuItem>
      <DropdownMenuItem onSelect={() => onOpenFile(file.path, file.workspaceId, file.location, { pin: true })}>
        <PanelRight className="h-3.5 w-3.5" />
        {t('filePanel:openInNewTab')}
      </DropdownMenuItem>
      {onDownloadFile && <DownloadItem file={file} onDownloadFile={onDownloadFile} />}
      {onPublishFile && (
        <DropdownMenuItem
          onSelect={() => {
            onPublishing?.(true);
            void onPublishFile(file.path, file.workspaceId).finally(() => onPublishing?.(false));
          }}
        >
          <Link2 className="h-3.5 w-3.5" />
          {t('filePanel:artifact.publishEllipsis')}
        </DropdownMenuItem>
      )}
    </>
  );
}
