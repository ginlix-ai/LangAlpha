import { useArtifactStatus, useOwnedArtifact } from '@/hooks/useArtifact';
import { targetFor } from '@/lib/artifactTarget';
import { useWorkspaceFolders } from '../contexts/WorkspaceContext';
import { basename } from '../utils/fileRefResolver';
import { PublishFrame, PublishReview } from './PublishReview';
import { usePageScout } from './viewers/html/usePageScout';

interface PublishDialogProps {
  open: boolean;
  workspaceId: string;
  /** Any spelling the panel holds; the record's `path` is canonical. */
  path: string;
  onClose: () => void;
}

/**
 * Publish a workspace file: share its `/a/<code>` link and cut a version. The
 * chat and the owner's comments are never part of it.
 */
export default function PublishDialog({ open, workspaceId, path, onClose }: PublishDialogProps) {
  return (
    <PublishFrame open={open} onClose={onClose}>
      {(onBusy) => <WorkspaceReview workspaceId={workspaceId} path={path} onBusy={onBusy} onClose={onClose} />}
    </PublishFrame>
  );
}

function WorkspaceReview({ workspaceId, path, onBusy, onClose }: {
  workspaceId: string;
  path: string;
  onBusy: (busy: boolean) => void;
  onClose: () => void;
}) {
  const root = useWorkspaceFolders()?.rootDir;
  // A file never recorded has no status to review, so this makes its private record.
  const owned = useOwnedArtifact(workspaceId, targetFor('file', path, root));
  const scout = usePageScout(workspaceId, owned.record?.path ?? null);
  // Read once before the scout loads the page, naming the code it will run,
  // and again once it has heard the page out.
  const statusQuery = useArtifactStatus(owned.record, { always: true, report: true, enabled: scout.reads });
  scout.follow(statusQuery.data?.page_sha256);
  return (
    <PublishReview
      owned={owned}
      statusQuery={statusQuery}
      scout={scout}
      workspaceId={workspaceId}
      name={owned.record?.name ?? basename(path)}
      drive={null}
      onBusy={onBusy}
      onClose={onClose}
    />
  );
}
