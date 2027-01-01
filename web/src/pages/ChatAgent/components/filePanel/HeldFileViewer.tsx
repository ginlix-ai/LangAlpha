/**
 * A file held apart from any workspace (`heldFile`), drawn by the viewer its
 * name picks. Markdown and code take the Drive's reading column.
 */
import { DriveFrame } from '@/pages/Drive/components/DriveFrame';
import '@/pages/Drive/Drive.css';
import { WorkspaceProvider } from '../../contexts/WorkspaceContext';
import type { ViewerCommentsTarget } from '../viewers/comments/ViewerComments';
import { FileViewer } from './FileViewer';
import type { FileBody } from './fileBody';
import { categorizeFileError } from './fileErrors';
import { heldFileMode, heldFileNoneCategory, type HeldFile } from './heldFile';

/** The viewer over a body read, or the reason there is none and a download. */
export function HeldFileViewer({ file, scope, body, failure, onRetry, onDownload, comments = null }: {
  file: HeldFile;
  /** Names the file among every other, so an image cached for one is never another's. */
  scope: string;
  body: FileBody | null;
  failure: unknown;
  onRetry: () => void;
  onDownload: () => void;
  comments?: ViewerCommentsTarget | null;
}) {
  const error = heldFileMode(file) === 'none' || body?.mode === 'none'
    ? { category: heldFileNoneCategory(file) }
    : failure ? categorizeFileError(failure) : null;
  return (
    <div className="drive-viewer">
      <WorkspaceProvider workspaceId={null} downloadFile={null} imageScope={scope}>
        <FileViewer
          path={file.name}
          body={body}
          loading={false}
          error={error}
          onRetry={onRetry}
          onDownload={onDownload}
          onDownloadInFallback={onDownload}
          onAnchorLink={(id) => document.getElementById(id)?.scrollIntoView({ block: 'start' })}
          proseClassName="drive-prose"
          comments={comments}
        />
      </WorkspaceProvider>
    </div>
  );
}

/** An HTML file's own text in a sandboxed frame, never on the app's origin, with no bridge and so no comments. */
export function HeldFilePage({ name, doc }: { name: string; doc: string }) {
  return (
    <div className="flex min-h-0 flex-1 flex-col">
      <DriveFrame docKey={null} doc={doc} title={name} comments={null} />
    </div>
  );
}
