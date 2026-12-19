import React, { Suspense, useCallback } from 'react';
import { useTranslation } from 'react-i18next';
import type { OpenFileHandler } from '../../utils/fileLocation';
import type { SubagentInfo } from '../ToolCallDetailView';
import type { ContextPayload } from '@/components/ui/chat-input.types';
import type { ApiAdapter, PanelTarget, PackTarget } from './types';
import type { BrowserViewSession } from './browserStream';
import type { FileTab, FileTabsApi } from './useFileTabs';
import type { CommentUi } from '../viewers/html/comments/useCommentUi';
import { CommentStoreContext, type CommentStore } from '../viewers/html/comments/commentStore';
import { BrowserViewer } from '../viewers/BrowserViewer';
import { StoreTab } from './StoreTab';
import { PACK_TAB_BODIES } from './tabKinds';
import { FileViewer, type FileViewerProps } from './FileViewer';
import { EmptyTab } from './EmptyTab';
import { useTranscriptRead, type TranscriptReader } from './useTranscript';
import { withCopy } from '@/i18n';
import { isFeatureEnabled, useFeatures } from '@/hooks/useFeatures';

// The gallery also loads the file panel, without the chat message tree.
const ChatTabBody = React.lazy(withCopy(() => import('./ChatTabBody'), ['automation', 'bots', 'mcp', 'models', 'plugins', ...__PACK_COPY_CHAT__]));
// Tool results draw market-data cards, and those carry the chart stack, so
// they load when looked at rather than with the panel.
const DetailPanel = React.lazy(withCopy(() => import('../DetailPanel'), ['automation', 'mcp']));
const SourcesPanel = React.lazy(() => import('../SourcesPanel'));
const ReceivedMessageDetail = React.lazy(() => import('../agentMessages/ReceivedMessageDetail').then((m) => ({ default: m.ReceivedMessageDetail })));
// A group chat's message and its files: drawn only where a group chat hosts the panel.
const PostTabBody = React.lazy(withCopy(() => import('../groupChats/PostTabBody'), ['bots', 'models']));
const PostFileTabBody = React.lazy(withCopy(() => import('../groupChats/PostFileTabBody'), ['bots']));
// The Drive tab is the Drive page's own code, its viewers and editor included.
const DriveTab = React.lazy(withCopy(() => import('@/pages/Drive/DriveTab'), ['drive', 'mcp', 'pageViewer']));

interface ActiveTabBodyProps {
  activeTab: FileTab;
  tabs: FileTabsApi;
  workspaceId: string;
  apiAdapter: ApiAdapter | null;
  target: PanelTarget | null;
  onTargetMemoryHandled?: (seq?: number) => void;
  onOpenFile: OpenFileHandler | null;
  onOpenSubagentTask: ((info: SubagentInfo) => void) | null;
  transcript: TranscriptReader | null;
  onAddContext: ((ctx: ContextPayload) => void) | null;
  /** Leaves the panel for the page that shows a pack tab's view whole. */
  onOpenPage: ((target: PackTarget) => void) | null;
  /** What the file viewer needs beyond the tab's own path: the bytes, the edit and focus state, and the handlers. */
  file: Omit<FileViewerProps, 'path' | 'workspaceId' | 'servePrefix' | 'onPageCount'>;
  onPageCount: (path: string, pages: number) => void;
  /** Whether the empty tab invites a drop. */
  canUpload: boolean;
  /** Null where the panel has no browser to show, as a share's does not. */
  browser: BrowserViewSession | null;
  /** The computer that browser runs on, named on its start page; null where
   *  the reader is not shown it. */
  browserComputer: string | null;
  /** The owner's comment controls; null where the reader keeps no comments. */
  commentUi: CommentUi | null;
  /** Where a file tab's comments are kept, where not the owner's records (`FilePanel`). */
  fileCommentStore?: CommentStore | null;
  /** The panel is the one in front. */
  active: boolean;
}

/** What fills the viewer slot for the active tab. Preview panes are rendered beside this, kept mounted. */
export function ActiveTabBody({
  activeTab, tabs, workspaceId, apiAdapter, target, onTargetMemoryHandled,
  onOpenFile, onOpenSubagentTask, transcript, onAddContext,
  onOpenPage, file, onPageCount, canUpload, browser, browserComputer, commentUi, fileCommentStore = null, active,
}: ActiveTabBodyProps): React.ReactNode {
  switch (activeTab.kind) {
    case 'chat':
      if (activeTab.sideChat) return null;
      return (
        <Suspense fallback={null}>
          <ChatTabBody key={activeTab.id} tab={activeTab} transcript={transcript} />
        </Suspense>
      );
    case 'preview':
      return null;
    case 'browser':
      return browser && <BrowserViewer view={browser} computerName={browserComputer} />;
    case 'pack':
      return (
        <PackTabBody
          tab={activeTab}
          tabs={tabs}
          workspaceId={workspaceId}
          onAddContext={onAddContext}
          onOpenPage={onOpenPage}
          commentUi={commentUi}
          active={active}
          canUpload={canUpload}
        />
      );
    case 'drive':
      return <DriveTabBody tab={activeTab} tabs={tabs} active={active} />;
    case 'tool':
      return (
        <ToolTabBody
          transcript={transcript}
          tab={activeTab}
          onOpenFile={onOpenFile}
          onOpenSubagentTask={onOpenSubagentTask}
        />
      );
    case 'memory':
    case 'status':
      return (
        <StoreTab
          kind={activeTab.kind}
          workspaceId={workspaceId}
          target={target}
          onTargetMemoryHandled={onTargetMemoryHandled}
          onOpenFile={onOpenFile}
        />
      );
    case 'message':
      return <MessageTabBody transcript={transcript} messageId={activeTab.messageId} />;
    case 'sources':
      return <SourcesTabBody transcript={transcript} messageId={activeTab.messageId} onOpenFile={onOpenFile} />;
    case 'post':
      return (
        <Suspense fallback={null}>
          {/* A message of its own each time: its list, draft and focus start over. */}
          <PostTabBody key={`${activeTab.threadId}:${activeTab.postId}`} tab={activeTab} tabs={tabs} />
        </Suspense>
      );
    case 'postFile':
      return (
        <Suspense fallback={null}>
          <PostFileTabBody key={`${activeTab.postId}:${activeTab.file.file_id}`} tab={activeTab} tabs={tabs} />
        </Suspense>
      );
    case 'file': {
      const path = activeTab.path;
      const viewer = (
        <FileViewer
          {...file}
          path={path}
          workspaceId={workspaceId}
          onPageCount={(pages) => onPageCount(path, pages)}
          servePrefix={apiAdapter?.servePrefix}
        />
      );
      return fileCommentStore ? <CommentStoreContext value={fileCommentStore}>{viewer}</CommentStoreContext> : viewer;
    }
    case 'empty':
      return <EmptyTab canUpload={canUpload} />;
    default:
      return activeTab satisfies never;
  }
}

/** A pack's tab, drawn by its kind's body; one this build carries no body for shows the empty tab. */
function PackTabBody({ tab, tabs, workspaceId, onAddContext, onOpenPage, commentUi, active, canUpload }: {
  tab: Extract<FileTab, { kind: 'pack' }>;
  tabs: FileTabsApi;
  workspaceId: string;
  onAddContext: ((ctx: ContextPayload) => void) | null;
  onOpenPage: ((target: PackTarget) => void) | null;
  commentUi: CommentUi | null;
  active: boolean;
  canUpload: boolean;
}): React.ReactNode {
  const { id, packKind, spec } = tab;
  const { updateTab, retargetTab } = tabs;
  const onChange = useCallback((next: object) => updateTab(id, next), [updateTab, id]);
  const onRetarget = useCallback((next: object) => retargetTab(id, packKind, next), [retargetTab, id, packKind]);
  const openPage = useCallback((ask: object) => onOpenPage?.({ kind: 'pack', packKind, ask }), [onOpenPage, packKind]);
  const Body = Object.hasOwn(PACK_TAB_BODIES, packKind) ? PACK_TAB_BODIES[packKind] : undefined;
  if (!Body) return <EmptyTab canUpload={canUpload} />;
  return (
    <Body
      spec={spec}
      tabId={id}
      workspaceId={workspaceId}
      onChange={onChange}
      onRetarget={onRetarget}
      onAddContext={onAddContext}
      onOpenPage={onOpenPage ? openPage : null}
      commentUi={commentUi}
      active={active}
    />
  );
}

/**
 * A place in the person's Drive, its moves kept as the tab's steps. Shown
 * only once a read of the flags says the Drive is on: a read that failed
 * keeps the tab, which a later read may show, without asking the Drive for
 * anything meanwhile.
 */
/**
 * Mounted only while its panel is the one in front: a chat put behind
 * another stays mounted, hidden, and the Drive would keep polling its change
 * feed there, while two hidden editors on one file would share its draft. The
 * tab keeps its place and the draft store its text, so it comes back as left.
 */
function DriveTabBody({ tab, tabs, active }: { tab: Extract<FileTab, { kind: 'drive' }>; tabs: FileTabsApi; active: boolean }): React.ReactNode {
  const { t } = useTranslation();
  const { data: features, isPending } = useFeatures();
  const { id } = tab;
  const { goDrive, trackDrive, pinTab } = tabs;
  const onPin = useCallback(() => pinTab(id), [pinTab, id]);
  const onTrack = useCallback((entryId: string) => trackDrive(id, entryId), [trackDrive, id]);
  if (!active) return null;
  if (!isFeatureEnabled(features, 'drive')) {
    return isPending ? null : (
      <p className="px-6 py-10 text-center text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
        {t('filePanel:driveUnavailable')}
      </p>
    );
  }
  return (
    <Suspense fallback={null}>
      <DriveTab tab={tab} onGo={(to, opts) => goDrive(id, to, opts)} onTrack={onTrack} onPin={onPin} />
    </Suspense>
  );
}

/** A call's result, following its live record: a running call's result shows as it lands. */
function ToolTabBody({ transcript, tab, onOpenFile, onOpenSubagentTask }: {
  transcript: TranscriptReader | null;
  tab: Extract<FileTab, { kind: 'tool' }>;
  onOpenFile: OpenFileHandler | null;
  onOpenSubagentTask: ((info: SubagentInfo) => void) | null;
}): React.ReactNode {
  const { t } = useTranslation();
  const toolCallProcess = useTranscriptRead(transcript, (reader) => reader.toolCall(tab.toolCallId, tab.agentId));
  // The tab holds only the id, so a record cleared from the chat (a
  // subagent card dismissed, say) leaves it nothing to draw.
  if (!toolCallProcess) {
    return (
      <p className="px-6 py-10 text-center text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
        {t('toolArtifact:toolCallGone')}
      </p>
    );
  }
  return (
    <Suspense fallback={null}>
      <DetailPanel
        key={JSON.stringify([tab.agentId, tab.toolCallId])}
        toolCallProcess={toolCallProcess}
        onOpenFile={onOpenFile ?? undefined}
        onOpenSubagentTask={onOpenSubagentTask ?? undefined}
      />
    </Suspense>
  );
}

/** A received agent message, following its row in the transcript. */
function MessageTabBody({ transcript, messageId }: {
  transcript: TranscriptReader | null;
  messageId: string;
}): React.ReactNode {
  const { t } = useTranslation();
  const message = useTranscriptRead(transcript, (reader) => reader.agentMessage(messageId));
  // The tab holds only the id, so a row the chat no longer has (a regenerated
  // turn) leaves it nothing to draw.
  if (!message) {
    return (
      <p className="px-6 py-10 text-center text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
        {t('chatView:chat.messageSlip.gone')}
      </p>
    );
  }
  return (
    <Suspense fallback={null}>
      <ReceivedMessageDetail key={messageId} message={message} />
    </Suspense>
  );
}

const readAllSources = (reader: TranscriptReader) => reader.allSources();

/** A turn's sources as they stream in, beside every turn's for the "All sources" scope. */
function SourcesTabBody({ transcript, messageId, onOpenFile }: {
  transcript: TranscriptReader | null;
  messageId: string;
  onOpenFile: OpenFileHandler | null;
}): React.ReactNode {
  const records = useTranscriptRead(transcript, (reader) => reader.sources(messageId));
  // Read only while this tab is up, so a thread streaming with a file in
  // front never pays for a merge nothing shows.
  const allRecords = useTranscriptRead(transcript, readAllSources);
  return (
    <Suspense fallback={null}>
      <SourcesPanel provenanceRecords={records} allRecords={allRecords} onOpenFile={onOpenFile ?? undefined} />
    </Suspense>
  );
}
