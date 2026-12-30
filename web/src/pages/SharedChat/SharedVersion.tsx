import React, { Suspense, useMemo, useState } from 'react';
import { BridgedFrame, type FrameSource } from '../ChatAgent/components/viewers/html/BridgedFrame';
import { ISOLATED_PAGE_SANDBOX, SERVED_HTML_SANDBOX } from '../ChatAgent/components/viewers/html/sandbox';
import { buildServeUrl, versionPrefix } from '../ChatAgent/components/viewers/html/wsfilesUrl';
import type { SharedPublicFileMetadata } from './api';
import type { SharedVersionState } from './useSharedVersion';
import { withCopy } from '@/i18n';
import './SharePage.css';

// A visitor to an HTML version never loads the file viewers.
const FileBody = React.lazy(withCopy(() => import('./SharedFileView').then((m) => ({ default: m.FileBody })), [
  'chatView', 'pageViewer', 'toolArtifact',
]));

/**
 * The version in a frame, its bridge giving it the app's theme and taking no
 * comments. A load with no hello is a document that is not the version's,
 * most likely the 404 its files answer once an Update or an unshare ended it,
 * and the link is read again for what replaced it.
 */
function VersionFrame({ metadata, title, onStale }: {
  metadata: SharedPublicFileMetadata;
  title: string;
  onStale: () => void;
}) {
  const { artifact_id: artifactId, seq, path, frame_base: base, isolated } = metadata;
  const doc = `${seq}\u0000${path}`;
  // Keyed by the version: a renewed grant names the same one under a new
  // base, and the document on screen keeps the address it loaded from. That
  // address lapses with its grant, so a frame that lost its document on one
  // since renewed loads the renewed one, once: then it is on the current base.
  const [loaded, setLoaded] = useState({ doc, base, reloads: 0 });
  if (loaded.doc !== doc) setLoaded({ doc, base, reloads: loaded.reloads });
  const source = useMemo<FrameSource>(() => ({
    key: `${doc}\u0000${loaded.reloads}`,
    src: buildServeUrl(versionPrefix(base, seq), path),
    sandbox: isolated ? ISOLATED_PAGE_SANDBOX : SERVED_HTML_SANDBOX,
  }), [doc, loaded.reloads, seq, path, base, isolated]);
  const lost = () => {
    onStale();
    if (loaded.base !== base) setLoaded({ doc, base, reloads: loaded.reloads + 1 });
  };

  return <BridgedFrame source={source} title={title} groundKey={artifactId} onUnbridged={lost} />;
}

/** A link's published version, read only: a page in its frame, any other file in its viewer. */
export function SharedVersion({ code, metadata, version, title, onStale }: {
  code: string;
  metadata: SharedPublicFileMetadata;
  version: SharedVersionState;
  title: string;
  /** Read the link again: the version on screen has stopped answering, or may have. */
  onStale: () => void;
}): React.ReactElement {
  return (
    <div className="share-content">
      {version.isHtml
        ? <VersionFrame metadata={metadata} title={title} onStale={onStale} />
        : (
          <Suspense fallback={null}>
            {/* Scoped by the version too: an Update keeps the path and changes the bytes. */}
            <FileBody
              scope={`share:${code}:v${metadata.seq}`}
              path={metadata.path}
              frameBase={version.prefix}
              foldersDropped={metadata.folders_dropped}
              onDownload={version.download}
              downloading={version.downloading}
              onGone={onStale}
            />
          </Suspense>
        )}
    </div>
  );
}
