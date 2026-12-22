import { useArtifactStatus, useDriveLink } from '@/hooks/useArtifact';
import { PublishFrame, PublishReview } from '../../ChatAgent/components/PublishReview';

/** The file whose link is opened, and the space it is in. */
export interface DriveShareTarget {
  /** As its routes address it. */
  space: string;
  entryId: string;
  name: string;
  /** A team's or the organization's space. */
  shared: boolean;
}

/** Share a Drive file by link: the review, versions and settings a workspace file's Publish has. */
export default function DriveShareDialog({ open, target, onClose }: { open: boolean; target: DriveShareTarget; onClose: () => void }) {
  return (
    <PublishFrame open={open} onClose={onClose}>
      {(onBusy) => <DriveReview target={target} onBusy={onBusy} onClose={onClose} />}
    </PublishFrame>
  );
}

function DriveReview({ target, onBusy, onClose }: { target: DriveShareTarget; onBusy: (busy: boolean) => void; onClose: () => void }) {
  const owned = useDriveLink(target.space, target.entryId);
  // No page is run to hear what it loads: the Drive draws an HTML file from its
  // own markup alone, so a file only its code asks for was never seen to load.
  const statusQuery = useArtifactStatus(owned.record, { always: true });
  return (
    <PublishReview
      owned={owned}
      statusQuery={statusQuery}
      scout={null}
      workspaceId={null}
      name={owned.record?.name ?? target.name}
      drive={target}
      onBusy={onBusy}
      onClose={onClose}
    />
  );
}
