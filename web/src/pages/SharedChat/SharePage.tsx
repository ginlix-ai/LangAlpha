import React, { Suspense, useEffect } from 'react';
import { Navigate, useLocation, useParams, useSearchParams } from 'react-router';
import { Loader } from '@/components/ui/loader';
import { driveHref, sectionOf } from '@/lib/driveLinks';
import { isHtmlFile } from '../ChatAgent/utils/filePaths';
import type { ShareMetadata } from './api';
import { useShareMetadata } from './useShareMetadata';
import { workspaceFilePath } from '../ChatAgent/utils/chatRoutes';
import ShareUnavailable from './ShareUnavailable';
import SharedAppView from './SharedAppView';
import { withCopy } from '@/i18n';
import { usePageTabTitle } from '@/components/PageTabs/usePageTabTitle';
import { cn } from '@/lib/utils';
import { useShareInApp } from './shareInApp';

// A file or app page never loads the chat replay, and an app page never loads
// the file viewers.
const SharedChatView = React.lazy(withCopy(() => import('./SharedChatView'), [
  'automation', 'bots', 'chatView', 'computers', 'filePanel', 'mcp', 'models', 'org', 'pageViewer', 'plugins', 'publish', 'toolArtifact', 'workspaces', ...__PACK_COPY_SHARED_CHAT__,
]));
const SharedFileView = React.lazy(withCopy(() => import('./SharedFileView'), [
  'chatView', 'filePanel', 'pageViewer', 'toolArtifact',
]));
const SharedPageView = React.lazy(withCopy(() => import('./SharedPageView'), ['filePanel']));
// The owner's own HTML file, live with comments; their other files read as a visitor's do.
const OwnerArtifactView = React.lazy(withCopy(() => import('./OwnerArtifactView'), [
  'chatView', 'filePanel', 'org', 'pageViewer', 'publish', 'workspaces',
]));

function titleOf(data: ShareMetadata): string {
  switch (data.kind) {
    case 'thread':
      return data.title || data.workspace_name;
    case 'file':
      return data.access === 'public' ? data.title || data.name : data.name;
    case 'app':
      return data.title;
    case 'drive':
    case 'workspace':
      return data.name;
    default:
      data satisfies never;
      return '';
  }
}

export function Loading() {
  const inApp = useShareInApp();
  return (
    <div className={cn('flex items-center justify-center', inApp ? 'h-full' : 'min-h-screen')} style={{ backgroundColor: 'var(--color-bg-page)' }}>
      <Loader size={24} className="text-(--color-text-tertiary)" />
    </div>
  );
}

/**
 * `/s/` (chats) and `/a/` (files and apps). One metadata read decides what
 * the code is and the page hands off to the view for it, so either prefix
 * opens any code, and so does `/shared/` in the app's shell (`SharedInApp`).
 */
export default function SharePage(): React.ReactElement {
  const { shareToken = '' } = useParams<{ shareToken: string }>();
  const [search] = useSearchParams();
  const { hash } = useLocation();
  const asVisitor = search.get('as') === 'visitor';
  // An app opened at a page other than its entry: an old preview URL's suffix.
  const path = search.get('path');
  const { data, refused, failed, refetch } = useShareMetadata(shareToken, { asVisitor, path });

  const title = data ? titleOf(data) : '';
  usePageTabTitle(title);
  useEffect(() => {
    if (!title) return;
    const previous = document.title;
    document.title = title;
    return () => { document.title = previous; };
  }, [title]);

  if (refused === 'gone') return <ShareUnavailable />;
  if (refused === 'membersOnly') return <ShareUnavailable variant="membersOnly" />;
  if (failed) return <ShareUnavailable variant="failed" onRetry={refetch} />;
  if (!data) return <Loading />;

  switch (data.kind) {
    case 'thread':
      return (
        <Suspense fallback={<Loading />}>
          <SharedChatView key={shareToken} shareToken={shareToken} access={data.grant} metadata={data} />
        </Suspense>
      );
    case 'file':
      return (
        <Suspense fallback={<Loading />}>
          {data.access === 'public'
            ? (
              <SharedPageView
                key={shareToken}
                code={shareToken}
                metadata={data}
                onStale={refetch}
              />
            )
            : isHtmlFile(data.path)
              ? <OwnerArtifactView key={shareToken} code={shareToken} metadata={data} />
              : <SharedFileView key={shareToken} code={shareToken} metadata={data} />}
        </Suspense>
      );
    case 'app':
      return <SharedAppView key={shareToken} code={shareToken} metadata={data} />;
    case 'drive':
      return <Navigate to={driveHref({ space: data.drive.space, file: data.drive.path, section: sectionOf(hash.slice(1)) })} replace />;
    case 'workspace':
      return <Navigate to={workspaceFilePath(data.workspace.id, data.workspace.path, hash.slice(1))} replace />;
    default:
      // A kind from a newer server than this tab: say so rather than crash.
      data satisfies never;
      return <ShareUnavailable variant="failed" onRetry={() => window.location.reload()} />;
  }
}
