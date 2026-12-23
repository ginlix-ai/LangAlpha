/**
 * A file on a group chat's post, in a tab of the workspace panel: a line
 * naming the message it came on (which opens that message's tab), where the
 * workspace has it (Save to workspace until it does) and Download, and the file drawn by the viewer its name picks,
 * as the Drive draws its files. An HTML page is framed inert, never on the
 * app's origin, with the page bridge where the server serves the page with
 * it.
 *
 * Its comments are the chat's spots on the file (`spotStore`): picked with
 * the gestures a workspace file takes, written in the chat's box, each a
 * message of the chat, read only for someone who may not post.
 */
import { useContext, useEffect, useEffectEvent, useMemo, useState, type ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import type { TFunction } from 'i18next';
import { skipToken, useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Download, FolderInput, FolderOpen } from 'lucide-react';
import { savePostFile } from '@/api/threadPosts';
import { ToastAction } from '@/components/ui/toast';
import { toast } from '@/components/ui/use-toast';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { chatTime } from '@/lib/format';
import { queryKeys } from '@/lib/queryKeys';
import { setFilePlace } from '@/lib/threadPosts';
import { DriveFrame } from '@/pages/Drive/components/DriveFrame';
import { DriveLoading } from '@/pages/Drive/components/DriveLoading';
import '@/pages/Drive/Drive.css';
import { FileViewer } from '../filePanel/FileViewer';
import { viewerFor } from '../filePanel/fileMeta';
import { commentViewer } from '../viewers/comments/commentViewer';
import { CommentTools } from '../viewers/html/comments/CommentTools';
import { CommentStoreContext } from '../viewers/html/comments/commentStore';
import { CommentSurfaceContext, type CommentSurface } from '../viewers/html/comments/commentSurface';
import { LazyCommentLayer } from '../viewers/html/comments/lazyCommentLayer';
import { useCommentUi } from '../viewers/html/comments/useCommentUi';
import { categorizeFileError } from '../filePanel/fileErrors';
import type { FileBody } from '../filePanel/fileBody';
import type { FileTab, FileTabsApi } from '../filePanel/useFileTabs';
import type { ViewerCommentsTarget } from '../viewers/comments/ViewerComments';
import { WorkspaceProvider } from '../../contexts/WorkspaceContext';
import { downloadPostFile, type PostFileRef } from '../threadPosts/postFileLinks';
import { GroupChatPanelContext, type GroupChatPanelHost } from './groupChatPanel';
import { spotPlace, spotStore, useSpotRoots } from './spotStores';
import { useChatPost } from './useGroupChatPosts';
import { postFileBodyQuery, postFileMode, postFileNoneCategory, postFilePageQuery, saveFailure } from './postFileBody';

const BAR_BUTTON = 'tap-target inline-flex shrink-0 items-center gap-1.5 rounded-md px-2 py-1 text-xs font-medium text-(--color-text-secondary) outline-hidden transition-colors hover:bg-(--color-bg-hover) hover:text-(--color-text-primary) focus-visible:ring-2 focus-visible:ring-ring disabled:opacity-60';

type PostFileTab = Extract<FileTab, { kind: 'postFile' }>;

export default function PostFileTabBody({ tab, tabs }: { tab: PostFileTab; tabs: Pick<FileTabsApi, 'patchTab'> }) {
  const host = useContext(GroupChatPanelContext);
  const fileRef: PostFileRef = { threadId: tab.threadId, postId: tab.postId, file: tab.file };
  const body = (tools: ReactNode, comments: ViewerCommentsTarget | null) => (
    <div className="@container flex h-full min-h-0 min-w-0 flex-col" data-testid="post-file-tab">
      <PostFileBar tab={tab} fileRef={fileRef} tools={tools} />
      {/* The comment layer fills the scroller's parent, so that box holds the file alone, not the bar. */}
      <div className="relative flex min-h-0 flex-1 flex-col">
        <div className="relative flex min-h-0 flex-1 flex-col overflow-auto">
          <PostFileView fileRef={fileRef} comments={comments} />
        </div>
      </div>
    </div>
  );
  // Comments are the chat's: a panel with no chat around it shows the file alone.
  if (!host || host.threadId !== tab.threadId) return body(null, null);
  const onAsked = () => tabs.patchTab(tab.id, (was) => (was.kind === 'postFile' ? { ...was, spot: undefined } : was));
  return <PostFileComments tab={tab} fileRef={fileRef} host={host} body={body} onAsked={onAsked} />;
}

/** The file with its spots: the store, the layer's target and the bar's tools. */
function PostFileComments({ tab, fileRef, host, body, onAsked }: {
  tab: PostFileTab;
  fileRef: PostFileRef;
  host: GroupChatPanelHost;
  body: (tools: ReactNode, comments: ViewerCommentsTarget | null) => ReactNode;
  /** The spot the tab was opened at is taken. */
  onAsked: () => void;
}) {
  const { t } = useTranslation();
  const ui = useCommentUi();
  const { threadId, postId, file } = tab;
  const spotFile = useMemo(() => ({ threadId, postId, fileId: file.file_id }), [threadId, postId, file.file_id]);
  const store = useMemo(() => spotStore(spotFile), [spotFile]);
  // The chat names no new comments on these while the file is up.
  const roots = useSpotRoots(spotFile);
  const { onShowing } = host;
  useEffect(() => {
    onShowing(roots);
    return () => onShowing([]);
  }, [roots, onShowing]);
  const place = spotPlace(postId, file.file_id);
  const readOnly = !host.me;
  const surface = useMemo<CommentSurface>(() => ({ readOnly, pictures: 'comment' }), [readOnly]);
  const target = useMemo<ViewerCommentsTarget>(
    () => ({ workspaceId: host.workspaceId, kind: place.kind, path: place.path, tabId: tab.id, ui, active: host.active }),
    [host.workspaceId, place.kind, place.path, tab.id, ui, host.active],
  );
  const takes = useTakesComments(fileRef);
  useEffect(() => {
    if (takes) void LazyCommentLayer.preload();
  }, [takes]);

  // Opened at a spot (its message in the chat, a comment just made on a
  // workspace file): the layer shows it once its spots are read.
  const { requestFocus } = ui;
  const asked = useEffectEvent((spot: string) => {
    onAsked();
    requestFocus({ kind: place.kind, path: place.path, commentId: spot });
  });
  useEffect(() => {
    if (tab.spot) asked(tab.spot);
  }, [tab.spot]);

  const tools = takes && (
    <CommentTools
      tabId={tab.id}
      workspaceId={host.workspaceId}
      target={place}
      ui={ui}
      variant="bar"
      modeTitle={t('pageViewer:comments.modeTitleFile')}
    />
  );
  return (
    <CommentStoreContext value={store}>
      <CommentSurfaceContext value={surface}>
        {body(tools, target)}
      </CommentSurfaceContext>
    </CommentStoreContext>
  );
}

/**
 * Whether the file is drawn by a viewer its comment layer goes over, so the
 * bar's comment tools have something to act on: an HTML page read with its
 * bridge, or a document whose viewer draws the layer once its bytes are in,
 * as the Drive decides (`bodyTakesComments`). Reads what the view reads.
 */
function useTakesComments(fileRef: PostFileRef): boolean {
  const qc = useQueryClient();
  const mode = postFileMode(fileRef.file);
  const page = useQuery({ ...postFilePageQuery(fileRef, 'comments'), enabled: mode === 'html' });
  const read = useQuery({ ...postFileBodyQuery(qc, fileRef), enabled: mode !== 'none' && mode !== 'html' });
  if (mode === 'html') return page.data != null;
  const body = read.data;
  if (!body || body.mode === 'none' || (body.content == null && body.buffer == null && body.ranged == null)) return false;
  return commentViewer(viewerFor(fileRef.file.name, body.mime), true) !== null;
}

/** Which message the file came on, its comment tools, and what to do with it. */
function PostFileBar({ tab, fileRef, tools }: { tab: PostFileTab; fileRef: PostFileRef; tools: ReactNode }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const now = useNow();
  const qc = useQueryClient();
  const host = useContext(GroupChatPanelContext);
  const atMs = Date.parse(tab.at);
  const time = Number.isNaN(atMs) ? null : chatTime(atMs, locale, now);
  const on = onWords(tab, t);
  const count = useChatPost(tab.threadId, tab.messageId)?.comments?.count ?? 0;
  const ours = !!host && host.threadId === tab.threadId;

  const placed = useFilePlace(tab.file);

  const save = useMutation({
    mutationFn: () => savePostFile(tab.threadId, tab.postId, tab.file.file_id),
    onSuccess: ({ path }) => {
      setFilePlace(qc, tab.file.file_id, path);
      host?.refreshFiles();
      toast({
        title: t('bots:postFiles.saved', { path }),
        action: host ? (
          <ToastAction altText={t('bots:postFiles.openSaved', { name: tab.file.name })} onClick={() => host.openWorkspaceFile(path)}>
            {t('bots:postFiles.openAction')}
          </ToastAction>
        ) : undefined,
      });
    },
    onError: (err) => {
      toast({ variant: 'destructive', title: t('bots:postFiles.saveFailed', { name: tab.file.name }), description: saveFailure(err, host?.describeAway ?? null) ?? undefined });
    },
  });
  const [downloading, setDownloading] = useState(false);
  const download = async () => {
    if (downloading) return;
    setDownloading(true);
    try {
      await downloadPostFile(qc, fileRef);
    } catch {
      toast({ variant: 'destructive', title: t('bots:postFiles.openFailed', { name: tab.file.name }) });
    } finally {
      setDownloading(false);
    }
  };

  const line = (
    <>
      <span className="min-w-0 truncate">{time ? t('bots:postFiles.onAt', { on, time }) : on}</span>
      {count > 0 && (
        <>
          <span aria-hidden className="shrink-0">·</span>
          <span className="shrink-0 font-medium text-(--color-text-primary)">{t('bots:groupChat.comments.count', { count })}</span>
        </>
      )}
    </>
  );
  return (
    <div className="flex min-h-[38px] shrink-0 items-center justify-between gap-2 border-b border-(--color-border-muted) py-1 pr-2 pl-4 text-xs" data-testid="post-file-bar">
      {ours ? (
        <button
          type="button"
          onClick={() => host.openMessage(tab.messageId)}
          className="tap-target -ml-1 flex min-w-0 items-center gap-1.5 rounded-md px-1 py-1 text-(--color-text-tertiary) outline-hidden transition-colors hover:text-(--color-text-primary) focus-visible:ring-2 focus-visible:ring-ring"
          title={t('bots:postFiles.openMessage')}
          data-testid="post-file-message"
        >
          {line}
        </button>
      ) : (
        <span className="flex min-w-0 items-center gap-1.5 text-(--color-text-tertiary)">{line}</span>
      )}
      <div className="flex shrink-0 items-center gap-0.5">
        {tools}
        {placed && ours ? (
          <button
            type="button"
            className={BAR_BUTTON}
            onClick={() => host.openWorkspaceFile(placed)}
            title={t('bots:postFiles.openPlaced', { path: placed })}
            data-testid="post-file-placed"
          >
            <FolderOpen className="h-3.5 w-3.5" aria-hidden />
            <span className="@max-2xl:sr-only">{t('bots:postFiles.placed')}</span>
          </button>
        ) : !placed && (
          <button
            type="button"
            className={BAR_BUTTON}
            onClick={() => save.mutate()}
            disabled={save.isPending}
            aria-busy={save.isPending || undefined}
            title={t('bots:postFiles.saveTitle')}
            data-testid="post-file-save"
          >
            <FolderInput className="h-3.5 w-3.5" aria-hidden />
            <span className="@max-2xl:sr-only">{t('bots:postFiles.save')}</span>
          </button>
        )}
        <button
          type="button"
          className={BAR_BUTTON}
          onClick={() => void download()}
          disabled={downloading}
          aria-busy={downloading || undefined}
          title={t('bots:postFiles.download')}
          data-testid="post-file-download"
        >
          <Download className="h-3.5 w-3.5" aria-hidden />
          <span className="@max-2xl:sr-only">{t('bots:postFiles.download')}</span>
        </button>
      </div>
    </div>
  );
}

/** Where in the workspace the file is: as a save or the feed said it since,
 *  by the file's id, else as the post said it when the tab was opened. */
function useFilePlace(file: PostFileTab['file']): string | null {
  const { data } = useQuery({ queryKey: queryKeys.threadPostFiles.place(file.file_id), queryFn: skipToken, gcTime: Infinity });
  return (typeof data === 'string' ? data : null) ?? file.workspace_path ?? null;
}

/** "On Kit's message", "On your comment". */
function onWords(tab: PostFileTab, t: TFunction): string {
  if (tab.comment) {
    if (tab.mine) return t('bots:postFiles.onYourComment');
    return tab.byName ? t('bots:postFiles.onComment', { name: tab.byName }) : t('bots:postFiles.onSomeoneComment');
  }
  if (tab.mine) return t('bots:postFiles.onYourMessage');
  return tab.byName ? t('bots:postFiles.onMessage', { name: tab.byName }) : t('bots:postFiles.onSomeoneMessage');
}

/**
 * The file drawn by its name's viewer, with the comment layer over it where
 * `comments` is given: the same target the Drive's file body takes, and for
 * HTML the page read with its comments bridge.
 */
function PostFileView({ fileRef, comments }: { fileRef: PostFileRef; comments: ViewerCommentsTarget | null }) {
  const { file } = fileRef;
  const mode = postFileMode(file);
  if (mode === 'html') return <PostFilePage fileRef={fileRef} comments={comments} />;
  return <PostFileDocument fileRef={fileRef} comments={comments} />;
}

function PostFileDocument({ fileRef, comments }: { fileRef: PostFileRef; comments: ViewerCommentsTarget | null }) {
  const qc = useQueryClient();
  const mode = postFileMode(fileRef.file);
  const read = useQuery({ ...postFileBodyQuery(qc, fileRef), enabled: mode !== 'none' });
  if (mode !== 'none' && read.isPending) return <DriveLoading />;
  return <PostFileViewer fileRef={fileRef} body={read.data ?? null} failure={read.error} onRetry={() => void read.refetch()} comments={comments} />;
}

/** The viewer over a body read, or the reason there is none and a download. */
function PostFileViewer({ fileRef, body, failure, onRetry, comments }: {
  fileRef: PostFileRef;
  body: FileBody | null;
  failure: unknown;
  onRetry: () => void;
  comments: ViewerCommentsTarget | null;
}) {
  const qc = useQueryClient();
  const { file } = fileRef;
  const download = () => void downloadPostFile(qc, fileRef).catch(() => {});
  const error = postFileMode(file) === 'none' || body?.mode === 'none'
    ? { category: postFileNoneCategory(file) }
    : failure ? categorizeFileError(failure) : null;
  return (
    <div className="drive-viewer">
      <WorkspaceProvider workspaceId={null} downloadFile={null} imageScope={`post:${fileRef.postId}:${file.file_id}`}>
        <FileViewer
          path={file.name}
          body={body}
          loading={false}
          error={error}
          onRetry={onRetry}
          onDownload={download}
          onDownloadInFallback={download}
          onAnchorLink={(id) => document.getElementById(id)?.scrollIntoView({ block: 'start' })}
          proseClassName="drive-prose"
          comments={comments}
        />
      </WorkspaceProvider>
    </div>
  );
}

/**
 * An HTML file: the page with its bridge where the server serves it so, else
 * its own text framed as it is, with no bridge and so no comments. Either way
 * a `srcDoc` frame under the served sandbox, never the app's origin.
 */
function PostFilePage({ fileRef, comments }: { fileRef: PostFileRef; comments: ViewerCommentsTarget | null }) {
  const qc = useQueryClient();
  const { file, postId } = fileRef;
  const page = useQuery(postFilePageQuery(fileRef, comments ? 'comments' : 'view'));
  const raw = useQuery({ ...postFileBodyQuery(qc, fileRef), enabled: page.isError });
  if (page.isPending || (page.isError && raw.isPending)) {
    return <div className="drive-html"><DriveLoading /></div>;
  }
  if (page.data != null) {
    const docKey = `post:${postId}:${file.file_id}`;
    return (
      <div className="flex min-h-0 flex-1 flex-col">
        <DriveFrame key={`${docKey}:${comments ? 'c' : 'v'}`} docKey={docKey} doc={page.data} title={file.name} comments={comments} />
      </div>
    );
  }
  if (raw.data?.content != null) {
    return (
      <div className="flex min-h-0 flex-1 flex-col">
        <DriveFrame docKey={null} doc={raw.data.content} title={file.name} comments={null} />
      </div>
    );
  }
  // The text could not be read either: why, and a download.
  return (
    <PostFileViewer
      fileRef={fileRef}
      body={raw.data ?? null}
      failure={raw.error}
      onRetry={() => { void page.refetch(); void raw.refetch(); }}
      comments={null}
    />
  );
}
