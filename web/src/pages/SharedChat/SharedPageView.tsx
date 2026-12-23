import React, { Suspense } from 'react';
import { Download, FolderOpen, HardDrive } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { useNavigate } from 'react-router';
import { withCopy } from '@/i18n';
import { driveHref } from '@/lib/driveLinks';
import { workspaceFilePath } from '../ChatAgent/utils/chatRoutes';
import { ShareTopBar, ShareTopBarAction } from './ShareTopBar';
import { SharedVersion } from './SharedVersion';
import { useShareInApp } from './shareInApp';
import { useSharedVersion } from './useSharedVersion';
import type { SharedPublicFileMetadata } from './api';

// Only in the app: a visitor has nowhere to save one.
const SaveCopyAction = React.lazy(withCopy(() => import('./SaveCopyAction'), ['drive']));

interface SharedPageViewProps {
  code: string;
  metadata: SharedPublicFileMetadata;
  /** Read the link again: the version on screen has stopped answering, or may have. */
  onStale: () => void;
}

/**
 * A file behind its `/a/` link, for anyone but its owner: the version that
 * was latest when the link was read, read only. No comments and no other
 * versions: those are the owner's. The page reads the link again when the
 * tab comes back and before the grant lapses; a new version then replaces
 * this one, and a stopped link takes the page away.
 */
export default function SharedPageView({ code, metadata, onStale }: SharedPageViewProps): React.ReactElement {
  const { t } = useTranslation();
  const navigate = useNavigate();
  // For a viewer who reaches the file itself, in the Drive or shared workspace it was published from.
  const { name, drive, workspace } = metadata;
  const label = metadata.title || name;
  const version = useSharedVersion(metadata, onStale);
  const { isHtml, download, downloading } = version;
  const copies = useShareInApp() && !drive && !workspace;

  return (
    <div className="share-page">
      <ShareTopBar
        name={label}
        actions={(drive || workspace || copies || !isHtml) && (
          <>
            {drive && (
              <ShareTopBarAction
                icon={HardDrive}
                label={t('filePanel:linkMenu.openInDrive')}
                onClick={() => void navigate(driveHref({ space: drive.space, file: drive.path }))}
              />
            )}
            {workspace && (
              <ShareTopBarAction
                icon={FolderOpen}
                label={t('filePanel:linkMenu.openInWorkspace')}
                onClick={() => void navigate(workspaceFilePath(workspace.id, workspace.path))}
              />
            )}
            {copies && <Suspense fallback={null}><SaveCopyAction code={code} name={name} /></Suspense>}
            {!isHtml && <ShareTopBarAction icon={Download} label={t('filePanel:download')} onClick={download} disabled={downloading} />}
          </>
        )}
      />
      <SharedVersion code={code} metadata={metadata} version={version} title={label} onStale={onStale} />
    </div>
  );
}
