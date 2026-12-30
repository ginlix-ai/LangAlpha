import React, { Suspense, useEffect, useRef, useState } from 'react';
import { cn } from '@/lib/utils';
import type { ViewerCommentsTarget } from '@/pages/ChatAgent/components/viewers/comments/ViewerComments';
import { LazyCommentLayer } from '@/pages/ChatAgent/components/viewers/html/comments/lazyCommentLayer';
import { SERVED_HTML_PERMISSIONS, SERVED_HTML_SANDBOX } from '@/pages/ChatAgent/components/viewers/html/sandbox';
import { useBridgeMessage, usePageBridge } from '@/pages/ChatAgent/components/viewers/html/usePageBridge';
import { DriveLoading } from './DriveLoading';
import '@/pages/ChatAgent/components/viewers/html/BridgedFrame.css';

/**
 * The longest the frame stays out of sight waiting for its `load`, which waits
 * on every script and font the page pulls: past it the page shows as it draws.
 */
const REVEAL_CAP_MS = 800;

/**
 * An HTML file that has only its text, no address of its own (a file on a
 * group chat's post), as a `srcDoc` frame. With a `docKey` it speaks the page bridge,
 * with the comment layer over it: its origin is opaque, so the bridge knows it
 * by its window alone (`usePageBridge` with origin `'null'`), and
 * `allow-same-origin` never joins its sandbox, since a `srcDoc` frame with it
 * would be the app. With none it is the markup as it is, on paper, no bridge:
 * what a page shows when its bridged read failed.
 */
export function DriveFrame({ docKey, doc, title, comments }: {
  /** Which document this is, one file at one content; null for the markup with no bridge. */
  docKey: string | null;
  doc: string;
  title: string;
  comments: ViewerCommentsTarget | null;
}) {
  const frameRef = useRef<HTMLIFrameElement>(null);
  // Out of sight until its document has loaded, or for a short while at
  // most: before that it is the blank paper a frame starts on, which flashed
  // white over a dark page before the report painted its own ground.
  const [shown, setShown] = useState(false);
  useEffect(() => {
    const cap = setTimeout(() => setShown(true), REVEAL_CAP_MS);
    return () => clearTimeout(cap);
  }, []);
  const bridge = usePageBridge({ frameRef, origin: docKey ? 'null' : null, frameKey: docKey });
  // The ground the page paints, drawn behind the frame and the layer.
  const [ground, setGround] = useState<string | null>(null);
  useBridgeMessage(bridge, 'page:ground', (message) => setGround(message.color));

  return (
    <div
      className={cn('drive-html', docKey && 'bridged-frame drive-html-page', shown && 'is-shown')}
      style={ground ? ({ '--page-ground': ground } as React.CSSProperties) : undefined}
    >
      {!shown && <DriveLoading />}
      <iframe
        ref={frameRef}
        className={docKey ? 'bridged-frame-doc' : cn('drive-html-frame', shown && 'is-shown')}
        data-state={docKey ? (shown ? 'shown' : 'pending') : undefined}
        title={title}
        srcDoc={doc}
        sandbox={SERVED_HTML_SANDBOX}
        allow={SERVED_HTML_PERMISSIONS}
        // A crafted link's query must not reach a page that reads its referrer.
        referrerPolicy="no-referrer"
        onLoad={() => setShown(true)}
      />
      {docKey && comments && (
        <div className="bridged-frame-overlay">
          {/* Its own boundary: the layer's chunk loading must not hide the page. */}
          <Suspense fallback={null}>
            <LazyCommentLayer
              tabId={comments.tabId}
              workspaceId={comments.workspaceId}
              target={comments}
              bridge={bridge}
              view={{ key: docKey, shown }}
              active={comments.active}
              ui={comments.ui}
              fileSha={comments.fileSha}
            />
          </Suspense>
        </div>
      )}
    </div>
  );
}
