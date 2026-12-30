import { Suspense, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useDriveFrame, type DrivePage } from '@/hooks/useDriveComments';
import { sectionOf } from '@/lib/driveLinks';
import type { ViewerCommentsTarget } from '@/pages/ChatAgent/components/viewers/comments/ViewerComments';
import { CodeFile } from '@/pages/ChatAgent/components/viewers/comments/code/CodeFile';
import { BridgedFrame } from '@/pages/ChatAgent/components/viewers/html/BridgedFrame';
import { LazyCommentLayer } from '@/pages/ChatAgent/components/viewers/html/comments/lazyCommentLayer';
import { useFragmentScroll, useFrameLinks } from '@/pages/ChatAgent/components/viewers/html/liveFrame';
import type { PageBridge } from '@/pages/ChatAgent/components/viewers/html/usePageBridge';
import { useDriveContext } from '../driveContext';
import { PaneProblem } from './PaneProblem';

/** A load waits on every script and font the page pulls, so past this the page shows as it draws. */
const COVER_CAP_MS = 800;

/**
 * An HTML file in the Drive, framed at an address of its own as a workspace's
 * is (`useDriveFrame`): its scripts run on an opaque origin and read nothing of
 * the app, what it names by relative path is the file beside it, and a link to
 * another file opens that in the Drive. The comment layer draws over it where
 * its current content takes comments; a page the server cannot bridge (one
 * that is not UTF-8) still shows, and `onDocumentFailed` says it takes none,
 * or that the page is back.
 */
export function DriveHtml({ content, name, source, page, comments, onDocumentFailed }: {
  content: string | null;
  name: string;
  source: boolean;
  page: DrivePage;
  comments: ViewerCommentsTarget | null;
  onDocumentFailed?: (failed: boolean) => void;
}) {
  if (source) {
    return (
      <div className="p-4">
        <CodeFile content={content ?? ''} language="html" lineRange={null} comments={comments} />
      </div>
    );
  }
  return <DrivePageFrame name={name} page={page} comments={comments} onDocumentFailed={onDocumentFailed} />;
}

function DrivePageFrame({ name, page, comments, onDocumentFailed }: {
  name: string;
  page: DrivePage;
  comments: ViewerCommentsTarget | null;
  onDocumentFailed?: (failed: boolean) => void;
}) {
  const { t } = useTranslation();
  const { here: { ref: space }, go } = useDriveContext();
  const { source, failed, retry, onUnbridged: unbridged } = useDriveFrame(space, page, comments ? 'comments' : 'view', () => onDocumentFailed?.(true));
  const [bridge, setBridge] = useState<PageBridge | null>(null);
  useFrameLinks(bridge, (path, fragment) => go({ file: path, section: sectionOf(fragment) }));
  // A link with a query of its own, or a script, leads the frame to another file, which this one's comments are not on.
  const onThisPage = (b: PageBridge) => b.path === null || b.path === page.path;
  useFragmentScroll(bridge, page.section ?? null, null);
  return (
    <div className="drive-html">
      <BridgedFrame
        source={source}
        title={name}
        groundKey={page.entryId}
        coverCapMs={COVER_CAP_MS}
        notice={failed ? <PaneProblem line={t('drive:errors.loadFailed')} onRetry={retry} /> : undefined}
        onBridge={(next) => {
          setBridge(next);
          if (next.ready && onThisPage(next)) onDocumentFailed?.(false);
        }}
        onUnbridged={unbridged}
        overlay={(shown, view) => comments && onThisPage(shown) && (
          // Its own boundary: the layer's chunk loading must not hide the page.
          <Suspense fallback={null}>
            <LazyCommentLayer
              tabId={comments.tabId}
              workspaceId={comments.workspaceId}
              target={comments}
              bridge={shown}
              view={view}
              active={comments.active}
              ui={comments.ui}
              fileSha={page.sha}
            />
          </Suspense>
        )}
      />
    </div>
  );
}
