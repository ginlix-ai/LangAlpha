import React, { useCallback, useEffect, useEffectEvent, useId, useMemo, useRef, useState, Suspense } from 'react';
import { Activity, BookMarked, FolderTree, Globe, HardDrive, LayoutDashboard, Upload } from 'lucide-react';
import { isFeatureEnabled, useFeatures } from '@/hooks/useFeatures';
import { useServerPacks } from '@/hooks/useServerPacks';
import { useTranslation } from 'react-i18next';
import { withCopy } from '@/i18n';
import { importAgain } from '@/lib/importAgain';
import { lazyView } from '@/lib/lazyWithMotion';
import { useWorkspace } from '@/hooks/useWorkspace';
import { workspaceComputerAction } from '../hooks/computerPanelStore';
import { useIsMobile } from '@/hooks/useIsMobile';
import { useNarrowContainer } from '@/hooks/useNarrowContainer';
import {
  readWorkspaceFile, readWorkspaceFileFull, writeWorkspaceFile, downloadWorkspaceFileAsArrayBuffer,
  openWorkspaceFileRanged, triggerFileDownload, resolveWorkspaceFile, LIVE, type FullRead,
} from '../utils/api';
import { folderLinkTarget, linkCandidates } from '../utils/fileRefResolver';
import type { SideFileArtifact } from './filePanel/sideChat';
import { useWorkspaceFolders } from '../contexts/WorkspaceContext';
import { classifyAgentPath, parseAgentPath } from '../utils/agentPaths';
import { writtenFilePath } from '../utils/fileArtifact';
import { useStableHandler } from '@/hooks/useStableHandler';
import { useHtmlViewMode } from './viewers/html/useHtmlViewMode';
import { useLatestRef } from '@/hooks/useLatestRef';
import { cn } from '@/lib/utils';
import { parseFragment, type FileLocation, type OpenFileHandler } from '../utils/fileLocation';
import FileHeaderActions from './FileHeaderActions';
import { useDownloadState, workspaceDownloadKey } from '../utils/downloadNotice';
import './FilePanel.css';

const SideChatPane = lazyView(withCopy(importAgain(() => import('./filePanel/SideChatPane')), ['automation', 'bots', 'mcp', 'models', 'plugins', 'sideChat', ...__PACK_COPY_CHAT__]));
const ExportPreviewModal = React.lazy(() => import('./ExportPreviewModal'));
const SaveToDrive = React.lazy(withCopy(() => import('@/pages/Drive/SaveToDrive'), ['drive']));

import type { ContextPayload } from '@/components/ui/chat-input.types';
import type { ApiAdapter, ChatTabSpec, PackTarget, PanelAccess, PanelTarget, TabKindName } from './filePanel/types';
import { EDITABLE_EXTENSIONS, getFileExtension, viewerFor } from './filePanel/fileMeta';
import { useFileUpload } from './filePanel/useFileUpload';
import { usePanelWork, type PanelWork } from './filePanel/usePanelWork';
import { useFileEdit } from './filePanel/useFileEdit';
import { usePanelConfirm } from './filePanel/usePanelConfirm';
import { selectionSourceName, useSelectionContext } from './filePanel/useSelectionContext';
import { ImageReply } from './selectionQuote/ImageReply';
import { SelectionQuote } from './selectionQuote/SelectionQuote';
import { useFileSelection } from './filePanel/useFileSelection';
import { useFileBackup } from './filePanel/useFileBackup';
import { useFileFocus } from './filePanel/useFileFocus';
import { FocusChip } from './filePanel/FocusChip';
import { useFileTabs, isListingTab, sameChat, tabKindName, type HistoryDirection } from './filePanel/useFileTabs';
import { liveViewsFor } from './filePanel/tabKinds';
import { useTreeFilter } from './filePanel/useTreeFilter';
import { useTreeInteraction, useTreeOpen } from './filePanel/useTreeInteraction';
import { useFileRefOpen } from './filePanel/useFileRefOpen';
import { PanelNotices } from './filePanel/PanelNotices';
import { RestoreOffer } from './RestoreOffer';
import { useSharedEntry, useWorkspaceCapabilities } from '@/hooks/useSharedWorkspaces';
import { FileContextMenu, type FileMenuAction } from './filePanel/FileContextMenu';
import { useFileDownloads } from './filePanel/useFileDownloads';
import { useFileBodyCache, useFileBody } from './filePanel/useFileBody';
import { useAnsweredElsewhere } from './filePanel/useAnsweredElsewhere';
import { useChangedFiles } from './filePanel/useChangedFiles';
import { countLines } from '../utils/fileLocation';
import { TabStrip } from './filePanel/TabStrip';
import { AnimatePresence } from '@/lib/framer';
import { isHomeWorkspace } from '@/lib/homeWorkspace';
import { TreeColumn } from './filePanel/TreeColumn';
import { WorkspaceSettingsHost } from './workspaceSettings/WorkspaceSettingsHost';
import { FileCrumbs } from './filePanel/FileCrumbs';
import { BrowserCrumbs } from './filePanel/BrowserCrumbs';
import { PreviewCrumbs } from './filePanel/PreviewCrumbs';
import { SiblingCrumbs } from './filePanel/SiblingCrumbs';
import { PreviewPanes } from './filePanel/PreviewPanes';
import { useFileComments } from './filePanel/useFileComments';
import { CommentStoreContext, type CommentStore } from './viewers/html/comments/commentStore';
import { commentViewer } from './viewers/comments/commentViewer';
import { useBrowserView } from './filePanel/useBrowserView';
import { useBrowserGone, useBrowserHere } from '../hooks/useBrowserHere';
import type { BrowserViewSession } from './filePanel/browserStream';
import { useComputer } from '../hooks/useComputers';
import { usePreviews } from './filePanel/usePreviews';
import { usePanelTarget } from './filePanel/usePanelTarget';
import { useCommentUi } from './viewers/html/comments/useCommentUi';
import { ActiveTabBody } from './filePanel/ActiveTabBody';
import type { NewTabMenu, PanelLauncher } from './filePanel/panelLaunchers';
import { useWatchTab } from './filePanel/useWatchTab';
import { useThreadStatus } from './chatView/threadStatus';
import type { FilesSource } from '../hooks/useWorkspaceFiles';
import { useComputerAway } from './filePanel/useComputerAway';
import { RouteLeaveGuardContext, type RouteLeaveGuard } from '../contexts/RouteLeaveGuardContext';
import type { SubagentInfo } from './ToolCallDetailView';
import type { TranscriptReader } from './filePanel/useTranscript';

/** Below this the tree cannot be a column without starving the viewer. */
const TREE_OVERLAY_WIDTH = 720;

interface FilePanelProps {
  onFileArtifact?: SideFileArtifact;
  workspaceId: string;
  /** Scopes the tab strip and names the thread whose wakeups the Status tab
   *  follows; absent for a chat that has not sent its first message, or a share. */
  threadId?: string | null;
  onClose: () => void;
  /** Lays the panel over what it sits beside, for a file that wants the
   *  width. Null where the host cannot: on mobile the panel covers the chat
   *  already. */
  onToggleExpanded?: (() => void) | null;
  expanded?: boolean;
  /** The host's header opens the panel with a toggle that the panel covers
   *  once open, so its close is that same toggle, pressed, in the same corner. */
  panelToggle?: boolean;
  /** What the chat asked the panel to show. A `file` target's `dir` stays on
   *  as the tree's scope until `onTargetHandled` clears it; a memory target
   *  stays until its tab has selected the entry. Each handled callback
   *  names the ask's `seq`, so a clear cannot drop an ask that landed since. */
  target?: PanelTarget | null;
  onTargetHandled?: (seq?: number) => void;
  onTargetMemoryHandled?: (seq?: number) => void;
  /** Leaves the panel for the page that shows a pack tab's view whole (a chart's market page). */
  onOpenPage?: ((target: PackTarget) => void) | null;
  /** Leaves for a subagent's own transcript, from a tool tab showing its task. */
  onOpenSubagentTask?: ((info: SubagentInfo) => void) | null;
  /** The chat's transcript, subscribed to by what reads it: a tool tab follows
   *  its call's record, a sources tab its turn's records, and the changed-file
   *  dot the write log, each as it lands. Absent where no chat is streaming. */
  transcript?: TranscriptReader | null;
  /** Opens a reference to another workspace (a `__wsref__` link inside a viewed file). */
  onOpenFile?: OpenFileHandler | null;
  /** This thread's Write/Edit paths in one workspace, newest first, for resolving a reference by name. */
  getRecentWritePaths?: ((workspaceId: string) => string[]) | null;
  files?: string[];
  /** The listing is the first of more: the folder holds more files than one listing brings back. */
  filesTruncated?: boolean;
  filesLoading?: boolean;
  filesError?: string | null;
  /** Where the listing came from: the computer, its backup, or nowhere, the
   *  computer away with no backup. While it is away nothing can change. */
  filesSource?: FilesSource | null;
  onRefreshFiles?: () => void;
  /** Whether this viewer may save a file's bytes. A copy-link share grants
   *  `allow_files` without `allow_download`, and the download endpoint refuses
   *  what `allow_files` alone opened, so an offered save fails after the click. */
  canDownload?: boolean;
  /** Lock to one file: no tree. */
  singleFileMode?: boolean;
  /** False keeps the strip in memory only, for the life of this mount: a panel
   *  browsing beside a gallery is not a conversation's strip. */
  persistTabs?: boolean;
  /** The chat this panel belongs to, stable for that chat's life. Before its
   *  first message the strip is held under it, so closing the panel or a
   *  layout change that remounts it does not lose what the chat opened. */
  chatKey?: string;
  /** False for a panel mounted off screen (a recently visited thread the chat
   *  keeps warm): it holds its strip but does not save it, since the saved
   *  strip is the one the reader is looking at. */
  isActive?: boolean;
  apiAdapter?: ApiAdapter | null;
  onAddContext?: ((ctx: ContextPayload) => void) | null;
  /** Who a quote from this panel goes to: the placeholder names them. */
  agentName?: string;
  showSystemFiles?: boolean;
  onToggleSystemFiles?: (() => void) | null;
  /** The guard the panel's own close runs, for whoever else can unmount the
   *  panel: it asks about unsaved edits, then leaves. Null once the panel is
   *  gone. */
  onLeaveGuardChange?: ((guard: RouteLeaveGuard | null) => void) | null;
  /** What kind of tab is in front, as it changes; null once the panel is gone.
   *  The host that sizes the panel reads this, since a pack's tab (a chart)
   *  can have a floor of its own. */
  onActiveTabKindChange?: ((kind: TabKindName | null) => void) | null;
  /** Set while the panel shows another workspace's files in place of the
   *  view's own: it names that workspace and offers the way back, asking
   *  first about unsaved edits as its own close does. */
  onReturnHome?: (() => void) | null;
  /** What the way back is labelled with; Home when unset. */
  returnLabel?: string | null;
  /** The browser view of the workspace shown, held by the host so it follows the
   *  workspace rather than the mount. None offers no Browser tab. */
  browserView?: BrowserViewSession | null;
  /** Where comments on the workspace's files are kept; left out, the owner's
   *  own records. A group chat's turns each into a message (`CommentStore`). */
  fileCommentStore?: CommentStore | null;
}

function WorkspacePanel({
  workspaceId,
  work,
  threadId = null,
  onClose,
  onToggleExpanded = null,
  expanded = false,
  panelToggle = false,
  target = null,
  onTargetHandled,
  onTargetMemoryHandled,
  onOpenPage = null,
  onOpenSubagentTask = null,
  transcript = null,
  onOpenFile = null,
  getRecentWritePaths = null,
  files = [],
  filesTruncated = false,
  filesLoading = false,
  filesError = null,
  filesSource = null,
  onRefreshFiles,
  canDownload = true,
  singleFileMode = false,
  persistTabs = true,
  chatKey,
  isActive = true,
  apiAdapter = null,
  onFileArtifact,
  onAddContext = null,
  agentName,
  showSystemFiles = false,
  onToggleSystemFiles = null,
  onLeaveGuardChange = null,
  onActiveTabKindChange = null,
  onReturnHome = null,
  returnLabel = null,
  browserView = null,
  fileCommentStore = null,
}: FilePanelProps & { work: PanelWork }): React.ReactElement {
  const { t } = useTranslation();
  const isMobile = useIsMobile();
  const panelRef = useRef<HTMLDivElement>(null);
  // The tree waits for the measurement: rendered docked before it, a narrow
  // panel painted the column for a frame and then animated it shut.
  const narrowOrUnmeasured = useNarrowContainer(panelRef, TREE_OVERLAY_WIDTH);
  const narrow = narrowOrUnmeasured ?? false;

  // A share reads through its own endpoints, which take no workspace id.
  // Memoised as one object: every hook below closes over these, and rebuilding
  // them per render would make each of those callbacks unstable in turn.
  const { readFileFn, readFileFullFn, downloadFileAsArrayBufferFn, openRangedFn, triggerDownloadFn, writeFileFn, resolveFileFn } = useMemo(() => {
    const adapter: Partial<ApiAdapter> = apiAdapter ?? {};
    const { readFile, readFileFull, downloadFileAsArrayBuffer, triggerDownload, writeFile, resolveFile } = adapter;
    return {
      // A share serves its files as they stand, never from a backup.
      readFileFn: readFile ? async (_: string, p: string) => ({ ...(await readFile(p)), from: LIVE }) : readWorkspaceFile,
      readFileFullFn: readFileFull
        ? async (_: string, p: string): Promise<FullRead> =>
          ({ content: (await readFileFull(p)).content, version: null, rewriting: false, from: LIVE })
        : readWorkspaceFileFull,
      downloadFileAsArrayBufferFn: downloadFileAsArrayBuffer
        ? async (_: string, p: string) => ({ buffer: await downloadFileAsArrayBuffer(p), from: LIVE })
        : downloadWorkspaceFileAsArrayBuffer,
      // A share's route redacts each file whole, so it has no ranges to read.
      openRangedFn: apiAdapter ? undefined : openWorkspaceFileRanged,
      triggerDownloadFn: triggerDownload ? (_: string, p: string) => triggerDownload(p) : triggerFileDownload,
      writeFileFn: writeFile
        ? async (_: string, p: string, c: string) => { await writeFile(p, c); return { version: null }; }
        : writeWorkspaceFile,
      resolveFileFn: apiAdapter
        ? resolveFile ?? null
        : (candidates: string[], recentWrites: string[]) => resolveWorkspaceFile(workspaceId, candidates, recentWrites),
    };
  }, [apiAdapter, workspaceId]);

  const { data: wsData } = useWorkspace(workspaceId);
  const folders = useWorkspaceFolders();
  // The reader's memory store opens here as a tab. A share reads through an
  // adapter with no workspace id: it browses someone else's files and has no
  // store to show.
  const capabilities = useWorkspaceCapabilities(workspaceId);
  const stores = !!workspaceId;
  // A file the tree never got is not a file that is gone, so this flag also
  // decides what a missed reference is told.
  const filesRestoreIncomplete = wsData?.files_restore_incomplete === true;

  // A share has no workspace id of its own, so its bodies are scoped to this
  // mount: two shares open at once must not read each other's bytes.
  const mountId = useId();
  const scope = workspaceId || `adapter:${mountId}`;
  const readers = useMemo(
    () => ({
      readFile: readFileFn, readFileFull: readFileFullFn,
      downloadFileAsArrayBuffer: downloadFileAsArrayBufferFn, openRanged: openRangedFn,
    }),
    [readFileFn, readFileFullFn, downloadFileAsArrayBufferFn, openRangedFn],
  );
  const cache = useFileBodyCache({ scope, workspaceId, readers });
  // Side writes aren't in the parent transcript's write log. Expire just
  // this body. Parked edits live separately in useFileEdit.
  const onSideFileArtifact: SideFileArtifact = useStableHandler((event, profileWritten) => {
    onFileArtifact?.(event, profileWritten);
    const { payload } = event;
    if (payload?.error || (payload?.operation !== 'Write' && payload?.operation !== 'Edit')) return;
    // A cloud write to /report.md also names its workspace cache key
    // report.md. Keep the resolved custom-root spelling as well.
    for (const path of new Set([writtenFilePath(payload, folders), payload.file_path])) {
      if (typeof path === 'string' && path) cache.invalidate(path, { cancelPending: true });
    }
  });

  const tabs = useFileTabs(workspaceId, threadId, { persist: persistTabs, active: isActive, chat: chatKey });
  const activeTab = tabs.activeTab;
  // The tree lists the workspace's files, so it sits beside a file or the
  // empty tab and nothing else: a chart, a tool result or an app is its own
  // surface, and the listing (and its notices) has no business there.
  const listingTab = isListingTab(activeTab);
  const selectedFile = activeTab.kind === 'file' ? activeTab.path : null;

  const previews = usePreviews(workspaceId);
  const { data: computer } = useComputer(wsData?.computer_id ?? null);
  const sharedWorkspace = useSharedEntry(workspaceId) != null;
  const browserHere = useBrowserHere(computer, sharedWorkspace);
  useBrowserView(
    browserView,
    workspaceId,
    wsData?.computer_id ?? null,
    computer,
    isActive && activeTab.kind === 'browser' && browserHere,
  );
  // A Browser tab kept from a computer that had one, or from before the reader
  // turned the browser off, closes once it is known there is none here.
  const browserGone = useBrowserGone();
  const browserTabId = tabs.tabs.find((t) => t.kind === 'browser')?.id ?? null;
  const closeBrowserTab = tabs.closeTab;
  useEffect(() => {
    if (browserGone && browserTabId) closeBrowserTab(browserTabId);
  }, [browserGone, browserTabId, closeBrowserTab]);
  // Publishing, comments, versions and a file's record are the owner's: a
  // share's panel changes nothing and shows a file alone. Decided here once,
  // and what acts on it reads this rather than deciding again.
  const servePrefix = apiAdapter?.servePrefix;
  const access = useMemo<PanelAccess>(
    () => (servePrefix != null ? { kind: 'share', servePrefix } : { kind: 'owner' }),
    [servePrefix],
  );
  const readOnly = access.kind === 'share';

  const { body, loading: fileLoading, error: readError, readAt, refetch } = useFileBody({
    cache, path: selectedFile, workspaceStatus: wsData?.status,
  });
  const fileContent = body?.content ?? null;
  const fileMime = body?.mime ?? null;

  const { selectionTooltip, selectionComposing, beginReply, dismissSelection, contentWrapperRef, contextMenu, setContextMenu, handleEditorTextSelect, handleAddSelectionContext, askAboutWords } =
    useSelectionContext({ selectedFile, fileContent, onAddContext });
  const commentUi = useCommentUi(onAddContext ? askAboutWords : null);
  const comments = access.kind === 'owner' ? commentUi : undefined;

  const { markRead, forget: forgetChanged, hasChanged } = useChangedFiles(transcript, workspaceId);
  useEffect(() => {
    if (selectedFile && readAt) markRead(selectedFile);
  }, [selectedFile, readAt, markRead]);
  // The read marks die with this mount, so the bytes they describe must too:
  // a panel reopened inside the body's fresh window would otherwise show
  // bytes written over while it was away and stamp that write as read. With
  // no observer left, marking stale issues no request; the active tab
  // re-reads on the way back in.
  const dropBodies = useEffectEvent(() => cache.invalidate());
  useEffect(() => () => dropBodies(), []);

  const downloads = useFileDownloads({ workspaceId, triggerDownloadFn, workspaceStatus: wsData?.status });
  const away = useComputerAway({
    filesSource, filesError, bodyFrom: body?.from, fileError: downloads.errorFor(selectedFile) ?? readError,
    computerId: wsData?.computer_id ?? null, backup: wsData ?? null, invalidate: cache.invalidate,
  });
  const { fileError } = away;

  const [exportModalOpen, setExportModalOpen] = useState(false);
  const [pageCounts, setPageCounts] = useState<Record<string, number>>({});

  const { uploadProgress, uploadSaving, cancelUpload, uploadError, setUploadError, fileInputRef, isDragOver, handleFileInputChange, handleDragEnter, handleDragLeave, handleDragOver, handleDrop } =
    useFileUpload({ workspaceId, work, onRefreshFiles, away });

  const setFileContent = useCallback((next: React.SetStateAction<string | null>) => {
    if (!selectedFile) return;
    const value = typeof next === 'function' ? next(fileContent) : next;
    cache.patchBody(selectedFile, { content: value, truncated: false });
  }, [cache, selectedFile, fileContent]);

  const { ask, dialog: confirmDialog } = usePanelConfirm();

  // A write lands in the sandbox, so the copy the panel holds and the backup
  // verdict beside it are both a version behind until they are re-read.
  const onSaveSettled = useCallback((path: string) => {
    cache.invalidate(path);
    onRefreshFiles?.();
  }, [cache, onRefreshFiles]);

  const edit = useFileEdit({
    tabId: activeTab.id, workspaceId, selectedFile, setFileContent, readFileFullFn, writeFileFn, ask, onSaveSettled,
    invalidate: cache.invalidate, away,
  });
  // Taken apart here: the hook hands back a new object every render, so a
  // callback that closed over `edit` would be new every render too.
  const { forgetTab, tabHasUnsavedChanges, anyUnsavedNow, handleStartEdit } = edit;

  // Reported on mount too, for a strip restored with a chart in front.
  const activeKind = tabKindName(activeTab);
  const reportActiveKind = useEffectEvent((kind: TabKindName | null) => onActiveTabKindChange?.(kind));
  useEffect(() => { reportActiveKind(activeKind); }, [activeKind]);
  useEffect(() => () => reportActiveKind(null), []);

  const viewer = selectedFile && !edit.isEditing ? viewerFor(selectedFile, fileMime) : 'other';
  const focus = useFileFocus({
    selectedFile,
    viewer,
    ready: !fileLoading && !fileError,
    editing: edit.isEditing,
    content: fileContent,
    truncated: !!body?.truncated,
    pageCount: selectedFile ? pageCounts[selectedFile] ?? null : null,
    containerRef: contentWrapperRef,
  });

  // A replay restores the reader's place and leaves their choice of view be.
  const htmlView = useHtmlViewMode(focus.replayed ? null : focus.htmlAnchor, focus.seq);
  const { setSource: setHtmlSource } = htmlView;

  // The file the owner reads takes comments, and an HTML one has versions,
  // unless its viewer failed: the fallback drew no comment layer.
  const [documentFailed, setDocumentFailed] = useState(false);
  const fileComments = useFileComments({
    workspaceId, tabId: activeTab.id, file: selectedFile, commentViewer: documentFailed ? null : commentViewer(viewer, !!body), source: htmlView.source,
    active: isActive, readAt: readAt ?? null, ui: comments, threadId, dismissSelection,
  });
  const htmlArtifactPath = fileComments.path;
  // The agent's edit to the HTML file in front is read at once, unlike other
  // files: the frame swaps it in over the old one with the place kept, and a
  // reader whose comments the agent is answering is waiting for exactly that.
  const htmlChanged = !!htmlArtifactPath && !edit.isEditing && hasChanged(htmlArtifactPath);
  useEffect(() => {
    if (htmlChanged && htmlArtifactPath) cache.invalidate(htmlArtifactPath);
  }, [htmlChanged, htmlArtifactPath, cache]);
  // So is one another chat's agent answers comments on, a bot's above all.
  useAnsweredElsewhere({
    workspaceId, threadId: threadId ?? null, readAt: readAt || null, onAnswer: cache.invalidate,
    path: comments && !fileCommentStore && !edit.isEditing ? selectedFile : null,
  });

  // Replay the tab's own location whenever it comes back to the front. A
  // location the tab has already been to is a replay; a new one is an ask.
  // A history step lands under a new tab id, so the step itself says it is a
  // revisit.
  const tabLocationSeq = activeTab.kind === 'file' ? activeTab.locationSeq : 0;
  const visitedLocations = useRef(new Map<string, number>());
  const steppedInHistory = useRef(false);
  useEffect(() => {
    const stepped = steppedInHistory.current;
    steppedInHistory.current = false;
    if (activeTab.kind !== 'file' || !activeTab.location) return;
    const replay = stepped || visitedLocations.current.get(activeTab.id) === tabLocationSeq;
    visitedLocations.current.set(activeTab.id, tabLocationSeq);
    focus.focusAt(activeTab.path, activeTab.location, replay);
  }, [activeTab.id, tabLocationSeq]); // eslint-disable-line react-hooks/exhaustive-deps

  // The folder a chat link pointed the tree at; it filters until the back
  // button clears it. The panel's own state rather than a reading of the
  // target: the target clears once handled, like every other kind, so a
  // remount does not replay the ask and pop the tree open again.
  const [scopeDir, setScopeDir] = useState<string | null>(() => (target?.kind === 'file' ? target.dir ?? null : null));
  const filter = useTreeFilter({ workspaceId, files, scopeDir, rootRef: panelRef });
  const { revealDir, showMatches, clearSearch } = filter;
  // A deleted file's tab goes with it, draft and cached bytes included, or the
  // strip keeps showing a file the tree no longer lists and a save would write
  // it back. No confirm: the reader just confirmed the delete, and the write
  // log never records a panel-side delete, so the close path's change marker
  // would not drop the body on its own.
  const forgetDeleted = useCallback((paths: string[]) => {
    const gone = new Set(paths);
    for (const tab of tabs.tabs) {
      if (tab.kind !== 'file' || !gone.has(tab.path)) continue;
      forgetTab(tab.id);
      forgetChanged(tab.path);
      cache.invalidate(tab.path);
      tabs.closeTab(tab.id);
    }
    tabs.forgetPaths(paths);
  }, [tabs, forgetTab, forgetChanged, cache]);
  const selection = useFileSelection({ workspaceId, work, filteredSortedFiles: filter.filteredSortedFiles, targetDirectory: scopeDir, onRefreshFiles, onDeleted: forgetDeleted, away });
  // A restore offer holds the folder's backup until the reader answers it.
  const restoreOffered = !!wsData?.files_restore_offered_at;
  const backup = useFileBackup({
    workspaceId,
    work,
    files,
    readOnly,
    computerId: wsData?.computer_id ?? null,
    restoreOffered,
  });
  // The notices' dismiss handlers close over these alone, not over the whole
  // selection and backup, which change with every file list.
  const { setDeleteError } = selection;
  const { setBackupResult } = backup;

  const { open: treeOpen, setOpen: setTreeOpen } = useTreeOpen(workspaceId, narrowOrUnmeasured);
  // The empty tab is the listing itself, laid across the whole body whatever
  // the column's own state; a file opened from it narrows it to the column,
  // or folds it away for a reader who keeps the column folded.
  const treeFull = activeTab.kind === 'empty' && !singleFileMode;
  const treeShown = !singleFileMode && listingTab && (treeOpen || treeFull);

  /** A breadcrumb segment points the tree at that directory. */
  const revealInTree = useCallback((dir: string) => {
    setTreeOpen(true);
    revealDir(dir);
  }, [setTreeOpen, revealDir]);

  /** Nothing the panel is showing over the viewer survives a file landing in it. */
  const onBeforeOpen = useCallback(() => {
    downloads.clearError();
  }, [downloads]);

  /** A reference nothing could settle: the tree, filtered to the name it used. */
  const landOnSearch = useCallback((ref: string, name: string, matches: string[]) => {
    showMatches(ref, name, matches);
    tabs.showListing();
    setTreeOpen(true);
    // A folder scope would hide candidates outside it, so it goes.
    setScopeDir(null);
  }, [showMatches, tabs, setTreeOpen]);

  const { openFileAt, openFileRef, retryOpen, cancelPending, isLookingUp } = useFileRefOpen({
    tabs,
    cache,
    hasChanged,
    files,
    workspaceStatus: wsData?.status,
    resolveFileFn,
    workspaceId,
    getRecentWritePaths,
    onBeforeOpen,
    clearSearch,
    onLandOnSearch: landOnSearch,
    refetch,
    root: folders?.rootDir,
  });

  // Stable, so a change mark moving, which makes a new `openFileAt`, does not
  // re-render the tree.
  const openFromTree = useStableHandler((path: string) => { void openFileAt(path); });
  const tree = useTreeInteraction({
    rootRef: panelRef, selection, narrow, activePath: selectedFile, openFile: openFromTree, setOpen: setTreeOpen,
  });

  // The person's Drive, where its feature is on. Only a read that says it is
  // off closes the Drive tabs a reload restored: one still on its way, or one
  // that failed, leaves them for a later read (their body waits for it), so
  // none is lost to a slow or failed request. An ask made meanwhile waits for
  // the read, and one that failed reads as off, as everywhere.
  const { data: features, isPending: featuresPending, isSuccess: featuresRead } = useFeatures();
  const offered = useServerPacks();
  const drive = isFeatureEnabled(features, 'drive');
  const driveOff = featuresRead && !drive;
  const driveTabIds = driveOff ? tabs.tabs.filter((tab) => tab.kind === 'drive').map((tab) => tab.id) : [];
  const driveTabsKey = driveTabIds.join(' ');
  const closeDriveTabs = useEffectEvent(() => tabs.closeTabs(driveTabIds));
  useEffect(() => {
    if (driveTabsKey) closeDriveTabs();
  }, [driveTabsKey]);

  usePanelTarget({
    target, tabs, previews, openFileRef, cancelPending,
    clearSearch, setTreeOpen, setScopeDir, onTargetHandled,
    onCommentFocus: comments?.requestFocus, drive: featuresPending ? null : drive,
  });

  // Opening a singleton tab drops a reference still resolving, like any other
  // open, and leaves every draft parked where it is.
  const openMemory = useCallback(() => { cancelPending(); tabs.openMemory(); }, [tabs, cancelPending]);
  const openDriveFolder = useCallback((dir: string) => {
    cancelPending();
    tabs.openDrive({ loc: { dir }, pin: true });
  }, [tabs, cancelPending]);
  // The person's Drive, from its root, where they have one and the panel is
  // theirs to browse from (not a share).
  const driveLauncher: PanelLauncher | null = !readOnly && drive
    ? { key: 'drive', label: t('filePanel:tabs.drive'), icon: HardDrive, open: () => openDriveFolder('') }
    : null;
  // A workspace file copied into that Drive, from the tree's menu: the file the
  // picker is open for.
  const [saveToDrive, setSaveToDrive] = useState<string | null>(null);


  // The chat's status, which the Status tab follows: a market watch, or a
  // pending wakeup, which fires server-side between turns.
  const trayContents = useThreadStatus()?.contents;
  useWatchTab(tabs, !!(trayContents?.watch || trayContents?.wakeups));

  // Stable: `retryOpen` is new with every file list and every change mark, and
  // the viewer this reaches should render only for its own file.
  const retry = useStableHandler(() => {
    downloads.clearError();
    retryOpen(selectedFile);
  });
  // A large PDF lost a slice, to a change in its file or a failed read. Not
  // `retry`: for a tab a reference opened, that re-asks the lookup, which
  // answers from the cache. Invalidating re-reads the body, since the tab on
  // show observes it. The path is the failed viewer's own: a slice can fail
  // just after another file opened, before that viewer has let go.
  const reloadChanged = useStableHandler((path: string) => {
    cache.invalidate(path);
  });

  // --- file actions ---

  const selectedDownloadState = useDownloadState(
    selectedFile ? workspaceDownloadKey(workspaceId, selectedFile) : null,
  );
  const contextMenuDownloadState = useDownloadState(
    contextMenu ? workspaceDownloadKey(workspaceId, contextMenu.filePath) : null,
  );
  const handleDownloadSelected = canDownload && selectedFile ? () => downloads.download(selectedFile) : undefined;
  const handleDownloadInFallback = canDownload && selectedFile ? () => downloads.downloadQuietly(selectedFile) : undefined;

  const handleContextMenuAction = useCallback((action: FileMenuAction, filePath: string) => {
    setContextMenu(null);
    if (action === 'add-context' && onAddContext) {
      tabs.openFile(filePath, { pin: true });
      onAddContext({ kind: 'file', path: filePath });
    } else if (action === 'open') {
      void openFileAt(filePath);
    } else if (action === 'open-new-tab') {
      void openFileAt(filePath, { pin: true });
    } else if (action === 'download') {
      downloads.download(filePath);
    } else if (action === 'download-many') {
      void downloads.downloadMany([...selection.selectedPaths]);
    } else if (action === 'save-to-drive') {
      setSaveToDrive(filePath);
    }
  }, [onAddContext, openFileAt, downloads, selection.selectedPaths, setContextMenu, tabs]);

  /**
   * Coming back to a tab whose file the agent has rewritten re-reads it. The
   * amber dot is the notice; arriving at the tab is the moment the reader
   * wants the new bytes, and re-reading every open tab the instant a write
   * lands would fight whoever is reading one of them.
   */
  const activateTab = useCallback((id: string) => {
    const tab = tabs.tabs.find((x) => x.id === id);
    if (tab?.kind === 'file' && hasChanged(tab.path)) cache.invalidate(tab.path);
    cancelPending();
    tabs.activate(id);
  }, [tabs, hasChanged, cache, cancelPending]);

  const newTab = useCallback(() => {
    cancelPending();
    tabs.newTab();
  }, [tabs, cancelPending]);

  const startEdit = useCallback(() => {
    tabs.pinTab(activeTab.id);
    void handleStartEdit();
  }, [tabs, activeTab.id, handleStartEdit]);

  // Citing a range is working with the file, so its tab stops being the loaned
  // one, the same rule the selection tooltip and the tree's menu follow.
  const addViewerContext = useCallback((ctx: ContextPayload) => {
    tabs.pinTab(activeTab.id);
    onAddContext?.(ctx);
  }, [tabs, activeTab.id, onAddContext]);

  // Every way out of this mount asks the question closing a dirty tab asks: a
  // route change fires no beforeunload, so the drafts would go with it. The
  // same guard is handed down to the tool tabs, whose result views carry links
  // off the route.
  const askDiscard = useCallback((discard: () => void) => ask(
    { title: t('filePanel:discardTitle'), message: t('filePanel:discardUnsaved'), confirmLabel: t('filePanel:discard') },
    discard,
  ), [ask, t]);

  const guardLeave = useCallback<RouteLeaveGuard>((go) => {
    if (anyUnsavedNow()) askDiscard(go);
    else go();
  }, [anyUnsavedNow, askDiscard]);

  // Every draft, parked or on screen, lives in this mount and dies with it, so
  // a wrapper that can unmount the panel leaves through this guard. Handed up
  // once and read through a ref, since the guard itself changes with every
  // keystroke; withdrawn on the way out, so nothing asks about a panel that is
  // already gone.
  const guardLeaveRef = useLatestRef(guardLeave);
  const reportLeaveGuard = useEffectEvent((guard: RouteLeaveGuard | null) => onLeaveGuardChange?.(guard));
  useEffect(() => {
    reportLeaveGuard((go) => guardLeaveRef.current(go));
    return () => reportLeaveGuard(null);
  }, [guardLeaveRef]);

  const leaveForPage = useCallback((target: PackTarget) => {
    guardLeave(() => onOpenPage?.(target));
  }, [guardLeave, onOpenPage]);

  // Always offered: on mobile the panel covers the chat, and a close that went
  // away with the draft left no way back.
  const closePanel = useCallback((afterClose?: () => void) => {
    guardLeave(() => { onClose(); afterClose?.(); });
  }, [guardLeave, onClose]);

  // Reads the strip as it is when the close runs, which the discard question
  // can put off while tabs come and go underneath it.
  const closeTabsNow = useStableHandler((ids: readonly string[]) => {
    const closing = tabs.tabs.filter((x) => ids.includes(x.id));
    if (!closing.length) return;
    for (const tab of closing) {
      forgetTab(tab.id);
      if (tab.kind === 'file') {
        // The marker is what forces a re-read on reopen; the cached bytes must
        // not outlive it, or a rewrite lands inside the body's fresh window.
        if (hasChanged(tab.path)) cache.invalidate(tab.path);
        forgetChanged(tab.path);
      }
    }
    // The last tab takes the panel with it, and the panel reopens on the
    // empty tab rather than on the one just closed. A file still being looked
    // up has no tab yet, so the panel stays for it to land in. Anything else
    // still pending is the closed tab's own, and is dropped.
    if (closing.length >= tabs.tabs.length && !isLookingUp()) {
      cancelPending();
      tabs.closeOut();
      onClose();
      return;
    }
    tabs.closeTabs(closing.map((x) => x.id));
  });

  // One question for the lot, the same one a single dirty tab asks.
  const closeTabs = useCallback((ids: readonly string[]) => {
    if (ids.some(tabHasUnsavedChanges)) askDiscard(() => closeTabsNow(ids));
    else closeTabsNow(ids);
  }, [tabHasUnsavedChanges, askDiscard, closeTabsNow]);

  // Back and Forward give a revisited chat a fresh tab id while DELETE is in flight.
  const closeDeletedChat = useStableHandler((chat: ChatTabSpec) => {
    tabs.forgetChat(chat);
    closeTabs(tabs.tabs.filter((tab) => tab.kind === 'chat' && sameChat(tab, chat)).map((tab) => tab.id));
  });

  // A step replaces what the tab shows, so it asks what closing the tab would.
  // Read at the moment it runs: the question can put it off while the strip
  // moves on, and a tab no longer in front is not the one the reader stepped.
  const stepHistoryNow = useStableHandler((id: string, dir: HistoryDirection) => {
    const target = tabs.activeId === id ? tabs.historyTarget(id, dir) : null;
    if (!target) return;
    forgetTab(id);
    if (target.kind === 'file' && hasChanged(target.path)) cache.invalidate(target.path);
    cancelPending();
    steppedInHistory.current = true;
    tabs.stepHistory(id, dir);
  });

  const stepHistory = (dir: HistoryDirection) => {
    const id = activeTab.id;
    if (tabHasUnsavedChanges(id)) askDiscard(() => stepHistoryNow(id, dir));
    else stepHistoryNow(id, dir);
  };

  const handleViewerLink = useStableHandler((href: string, linkWorkspaceId?: string, location?: FileLocation, opts?: { rooted?: boolean; pin?: boolean }) => {
    // A relative link can climb into a workspace's folder, read from the
    // working directory or joined onto this file's directory, and a path out
    // of the workspace can only mean that. A sibling's folder opens there;
    // this workspace's own names a spot from its root, as a rooted link does.
    const folder = linkWorkspaceId || opts?.rooted ? null : folderLinkTarget(href, selectedFile, folders);
    if (folder?.workspaceId) {
      onOpenFile?.(folder.path, folder.workspaceId, location);
      return;
    }
    const path = folder?.path ?? href;
    const rooted = !!opts?.rooted || !!folder;
    const otherWorkspace = !!linkWorkspaceId && linkWorkspaceId !== workspaceId;
    const kind = classifyAgentPath(path, folders?.rootDir).kind;
    const directory = parseAgentPath(path, folders?.rootDir).directory;
    // A folder inside a viewed file is written relative to it, the same as a
    // file link, but the router takes the path as given, so the join happens here.
    const linkTarget = directory && kind === 'file' && !otherWorkspace
      ? linkCandidates(path, rooted ? null : selectedFile, folders?.rootDir)[0]
      : path;
    if (otherWorkspace || kind !== 'file' || directory) {
      onOpenFile?.(linkTarget, linkWorkspaceId, location);
      return;
    }
    // A rooted reference named where it starts, so the open file's directory is
    // not a reading it invited.
    void openFileRef(path, { fromFile: rooted ? null : selectedFile, location, pin: opts?.pin });
  });

  // A link in a framed document opens beside it, so the document cannot stay
  // the preview tab the new one would take over. Its path starts at the workspace.
  const handleFrameLink = useStableHandler((path: string, fragment: string) => {
    tabs.pinTab(activeTab.id);
    handleViewerLink(path, undefined, parseFragment(fragment) ?? undefined, { rooted: true, pin: true });
  });

  const handleAnchorLink = useStableHandler((fragment: string) => {
    if (selectedFile) focus.focusAt(selectedFile, parseFragment(fragment));
  });

  // Editing needs a text viewer under it: the pdf, excel and html readers are
  // not editors, and an image or a parked tool result is not text. A CSV reads
  // in the grid but edits as the text it is; a file already in the editor
  // keeps its verdict and its draft, and its Save says why it waits.
  const canEdit = !!(selectedFile && !readOnly && !fileError && (!away.blockedReason || edit.isEditing)
    && EDITABLE_EXTENSIONS.has(getFileExtension(selectedFile))
    && (edit.isEditing || viewer === 'code' || viewer === 'markdown' || viewer === 'csv'));

  const meta = useMemo(() => {
    if (!selectedFile || !body) return null;
    const pages = pageCounts[selectedFile];
    if (body.mime === 'pdf') return pages ? t('filePanel:metaPages', { count: pages }) : null;
    if (body.content == null) return null;
    const lines = countLines(body.content);
    return body.truncated ? t('filePanel:metaFirstLines', { count: lines }) : t('filePanel:metaLines', { count: lines });
  }, [selectedFile, body, pageCounts, t]);

  /** Opening a running app from the tree: the tab it already has, or a new one. */
  const openPreviewTab = useCallback((port: number) => {
    const entry = previews.byPort.get(port);
    cancelPending();
    tabs.openPreview({ port, title: entry?.title, path: entry?.path, command: entry?.command });
    previews.ensure(port);
  }, [previews, tabs, cancelPending]);

  // The live views a tab can show besides files, each only where it has a place:
  // none on a share, the browser only beside a computer that has one.
  const liveViews: PanelLauncher[] = readOnly ? [] : liveViewsFor(offered).flatMap((view): PanelLauncher[] => {
    if ('pack' in view) {
      const { key, labelKey, icon, kind, ask } = view.pack;
      return [{ key, label: t(labelKey), icon, open: () => { cancelPending(); tabs.openTab(kind, ask({ workspaceId, persist: persistTabs })); } }];
    }
    return browserView && workspaceId && browserHere ? [{ key: 'browser', label: t('filePanel:browserTab'), icon: Globe, open: () => { cancelPending(); tabs.openBrowser(); } }] : [];
  });

  // Pinned above the tree's listing: the reader's stores, then the live views.
  const pinned: PanelLauncher[] = [
    ...(stores ? [{ key: 'memory', label: t('filePanel:tabs.memory'), icon: BookMarked, open: openMemory }] : []),
    ...(driveLauncher ? [driveLauncher] : []),
    ...liveViews,
  ];

  // The thread's Status is one tab, so picking it again brings that tab
  // forward. A panel with no thread (the gallery's) has no Status to show.
  const openSettings = workspaceComputerAction(wsData, !readOnly && capabilities.machineSettings);
  const settingsWorkspace = !readOnly && capabilities.machineSettings && wsData && !isHomeWorkspace(wsData) ? wsData : null;
  const [workspaceSettingsOpen, setWorkspaceSettingsOpen] = useState(false);
  const openStatus = threadId ? () => { cancelPending(); tabs.openStatus(); } : null;

  // A right click on the new tab button picks what the tab opens on: the
  // files, as a plain click gives, a live view, the thread's Status, or a
  // running app's tab. Each one opens beside the tab in front, or on the tab
  // it already has.
  const newTabMenu: NewTabMenu = {
    kinds: [
      { key: 'files', label: t('filePanel:files'), icon: FolderTree, open: newTab },
      ...(driveLauncher ? [driveLauncher] : []),
      ...liveViews,
      ...(openStatus ? [{ key: 'status', label: t('filePanel:tabs.status'), icon: Activity, open: openStatus }] : []),
    ],
    apps: previews.previews.map((app) => ({
      key: `app:${app.port}`, label: app.title || `:${app.port}`, icon: LayoutDashboard, open: () => openPreviewTab(app.port),
    })),
  };

  // Only a tab the tree sits beside takes a drop; every other kind shows
  // something that is not a folder. The tree takes it too, which on the
  // empty tab is all there is to drop on.
  const canDropHere = !readOnly && listingTab;

  const onPageCount = useCallback((path: string, pages: number) => {
    setPageCounts((prev) => (prev[path] === pages ? prev : { ...prev, [path]: pages }));
  }, []);

  return (
    <RouteLeaveGuardContext value={guardLeave}>
    <div className={cn('file-panel', expanded && 'is-expanded')} ref={panelRef} onKeyDown={tree.onEscape}>
      <TabStrip
        tabs={tabs.tabs}
        activeId={tabs.activeId}
        onActivate={activateTab}
        onClose={closeTabs}
        onPin={tabs.pinTab}
        transcript={transcript}
        onNewTab={readOnly ? null : newTab}
        newTabMenu={newTabMenu}
        // A panel locked to one file still replaces it in place, and a step
        // only revisits what this panel already showed.
        history={{
          onBack: tabs.historyTarget(activeTab.id, 'back') ? () => stepHistory('back') : null,
          onForward: tabs.historyTarget(activeTab.id, 'forward') ? () => stepHistory('forward') : null,
        }}
        hasChanged={hasChanged}
        treeOpen={treeShown}
        // On the empty tab the tree is the tab, not a column to fold.
        onToggleTree={singleFileMode || activeTab.kind !== 'file' ? null : () => setTreeOpen((v) => !v)}
        expanded={expanded}
        onToggleExpanded={onToggleExpanded}
        onPanelClose={closePanel}
        backArrow={isMobile}
        panelToggle={panelToggle}
      />

      {onReturnHome && (
        <SiblingCrumbs workspaceName={wsData?.name ?? ''} onReturnHome={() => guardLeave(onReturnHome)} returnLabel={returnLabel} />
      )}

      {activeTab.kind === 'preview' && (
        <PreviewCrumbs
          entry={previews.byPort.get(activeTab.port) ?? { port: activeTab.port, url: '', loading: true, reloadToken: 0 }}
          onRefresh={() => previews.refresh(activeTab.port)}
          workspaceId={workspaceId}
          threadId={threadId}
          readOnly={readOnly}
        />
      )}

      {activeTab.kind === 'browser' && browserView && <BrowserCrumbs view={browserView} computer={capabilities.machineSettings ? computer ?? null : null} />}

      {selectedFile && (
        <FileCrumbs
          path={selectedFile}
          onOpenDir={revealInTree}
          // A page in front of the owner has its version and comments to say
          // there; its line count is the markup's, read under Source.
          meta={fileComments.hideMeta ? null : meta}
          unsaved={edit.hasUnsavedChanges}
          chip={focus.chip && (
            <FocusChip state={focus.chip} onJump={focus.jump} onDismiss={() => { focus.dismiss(); tabs.clearLocation(activeTab.id); }} />
          )}
          artifact={fileComments.crumbs}
          tools={fileCommentStore ? <CommentStoreContext value={fileCommentStore}>{fileComments.tools}</CommentStoreContext> : fileComments.tools}
          actions={(
            <FileHeaderActions
              selectedFile={selectedFile}
              isEditing={edit.isEditing}
              workspaceId={workspaceId}
              fileContent={fileContent}
              fileMime={fileMime}
              canEdit={canEdit}
              onStartEdit={startEdit}
              onOpenExportModal={() => setExportModalOpen(true)}
              triggerDownloadFn={triggerDownloadFn}
              canDownload={canDownload}
              readFileFullFn={readFileFullFn}
              access={access}
              openPublish={fileComments.openPublish}
              artifactDoc={fileComments.doc}
              htmlSource={htmlView.source}
              // Only where the viewer is up to switch: not while loading, nor on an error card.
              onToggleHtmlSource={viewer === 'html' && !fileLoading && !fileError ? () => setHtmlSource((v) => !v) : null}
              editorRef={edit.editorRef}
              canUndo={edit.canUndo}
              canRedo={edit.canRedo}
              hasUnsavedChanges={edit.hasUnsavedChanges}
              showDiff={edit.showDiff}
              setShowDiff={edit.setShowDiff}
              isSaving={edit.isSaving}
              saveError={edit.saveError}
              onSave={edit.handleSave}
              onCancelEdit={edit.handleCancelEdit}
            />
          )}
        />
      )}

      <PanelNotices
        uploadProgress={uploadProgress}
        error={uploadError || selection.deleteError}
        onDismissError={() => { setUploadError(null); setDeleteError(null); }}
        // The tree shows this itself; the body takes it over while the tree is
        // folded or absent, so a listing that failed is never a silent blank.
        // A tab that is not a listing carries neither notice.
        filesError={treeShown || !listingTab ? null : away.filesError}
        filesRestoreIncomplete={treeShown || !listingTab ? false : filesRestoreIncomplete}
        backupNotice={listingTab ? away.backupNotice : null}
        // Kept up while the files are live too: nothing else says the copy
        // a restore would come from is falling behind.
        backupFailing={listingTab ? away.backupFailing : null}
        onRefreshFiles={onRefreshFiles}
        busy={selection.deleteLoading || backup.backingUp || uploadSaving}
        backupResult={backup.backupOff ? null : backup.backupResult}
        // Said where the files are listed, and only to the folder's owner,
        // who is the one able to answer it.
        restoreOffer={restoreOffered && listingTab && !readOnly && capabilities.restoreOffer && workspaceId
          ? <RestoreOffer workspaceId={workspaceId} variant="notice" />
          : null}
        onDismissBackupResult={() => setBackupResult(null)}
        editing={edit.isEditing}
      />

        <div
          className="file-panel-body"
          onDragEnter={canDropHere ? handleDragEnter : undefined}
          onDragLeave={canDropHere ? handleDragLeave : undefined}
          onDragOver={canDropHere ? handleDragOver : undefined}
          onDrop={canDropHere ? handleDrop : undefined}
        >
          {canDropHere && isDragOver && (
            <div className="file-panel-drag-overlay">
              <Upload className="h-8 w-8" style={{ color: 'var(--color-accent-primary)' }} />
              <span>{t('filePanel:dropToUpload')}</span>
            </div>
          )}
          {/* Still mounted under a full tree, at no width: the running apps'
              frames live in it, and a frame moved or dropped reloads. */}
          <div className="file-panel-viewer">
            {/* font-content only while reading a file: the tree stays on the UI font. */}
            <div className={`file-panel-content${selectedFile ? ' font-content' : ''}`} ref={contentWrapperRef}>
              <ImageReply surfaceRef={contentWrapperRef} enabled={!!onAddContext && isActive !== false} paused={!!selectionTooltip || commentUi.modeTab === activeTab.id} agentName={agentName} onAddContext={onAddContext} />
              {selectionTooltip && selectedFile && (
                <SelectionQuote
                  key={selectionTooltip.id}
                  anchor={selectionTooltip}
                  composing={selectionComposing}
                  hidden={!onAddContext || isActive === false}
                  boundsRef={contentWrapperRef}
                  label={t('context.quote.from', { name: selectionSourceName(selectionTooltip.path ?? selectedFile, selectionTooltip) })}
                  placeholder={agentName ? t('context.quote.reply', { name: agentName }) : t('context.quote.replyGeneric')}
                  addLabel={selectionTooltip.lineStart != null
                    ? (selectionTooltip.lineEnd !== selectionTooltip.lineStart
                        ? t('context.addLinesToContext', { start: selectionTooltip.lineStart, end: selectionTooltip.lineEnd })
                        : t('context.addLineToContext', { line: selectionTooltip.lineStart }))
                    : t('context.addToContext')}
                  onAdd={(reply) => {
                    tabs.pinTab(activeTab.id);
                    handleAddSelectionContext(reply);
                  }}
                  onReply={() => beginReply(selectionTooltip)}
                  onDismiss={dismissSelection}
                  asks
                  onComment={fileComments.selectionComment(selectionTooltip)}
                />
              )}
              {/* A side chat owns its stream for the lifetime of the tab. */}
              {tabs.tabs.map((tab) => tab.kind === 'chat' && tab.sideChat && (
                <Suspense key={tab.id} fallback={null}>
                  <SideChatPane
                    side={tab.sideChat}
                    parentId={threadId}
                    onAddContext={onAddContext}
                    onOpenFile={onOpenFile ?? undefined}
                    onFileArtifact={onSideFileArtifact}
                    title={tab.title}
                    active={!treeFull && tab.id === activeTab.id && isActive !== false}
                    onCreated={(id) => tabs.patchTab(tab.id, (current) =>
                      current.kind === 'chat' && current.sideChat === tab.sideChat && current.chatId !== `side:${id}`
                        ? { ...current, chatId: `side:${id}` }
                        : current)}
                    onDeleted={() => closeDeletedChat(tab)}
                  />
                </Suspense>
              ))}
              <PreviewPanes tabs={tabs.tabs} activeId={activeTab.id} previews={previews} workspaceId={readOnly ? null : workspaceId} />
              {!treeFull && (
              <ActiveTabBody
                activeTab={activeTab}
                browser={browserView}
                browserComputer={computer?.name ?? null}
                commentUi={comments ?? null}
                fileCommentStore={fileCommentStore}
                active={isActive !== false}
                tabs={tabs}
                workspaceId={workspaceId}
                apiAdapter={apiAdapter}
                target={target}
                onTargetMemoryHandled={onTargetMemoryHandled}
                onOpenFile={onOpenFile}
                onOpenSubagentTask={onOpenSubagentTask}
                transcript={transcript}
                onAddContext={onAddContext}
                onOpenPage={onOpenPage ? leaveForPage : null}
                file={{
                  body,
                  loading: fileLoading,
                  error: fileError,
                  onRetry: retry,
                  onFileChanged: reloadChanged,
                  onDownload: handleDownloadSelected,
                  downloadState: selectedDownloadState,
                  onDownloadInFallback: handleDownloadInFallback,
                  onDocumentFailed: setDocumentFailed,
                  focus,
                  isEditing: edit.isEditing,
                  editContent: edit.editContent,
                  originalContent: edit.originalContent,
                  showDiff: edit.showDiff,
                  editorRef: edit.editorRef,
                  editorModelPath: edit.modelPath,
                  onEditorChange: edit.handleEditorChange,
                  onUndoRedoChange: edit.handleUndoRedoChange,
                  onEditorTextSelect: handleEditorTextSelect,
                  onAddContext: onAddContext ? addViewerContext : null,
                  onViewerLink: handleViewerLink,
                  onFrameLink: handleFrameLink,
                  onAnchorLink: handleAnchorLink,
                  htmlSource: htmlView.source,
                  htmlArtifact: fileComments.view,
                  comments: fileComments.target,
                }}
                onPageCount={onPageCount}
                canUpload={!readOnly}
              />
              )}
            </div>
          </div>

          {/* A full tree is the same at any width, so it need not wait for
              the measurement the column's placement does. */}
          {(narrowOrUnmeasured !== null || treeFull) && (
          <AnimatePresence initial={false}>
          {treeShown && (
            <TreeColumn
              key="tree"
              filter={filter}
              selection={selection}
              backup={backup}
              filesLoading={filesLoading}
              filesError={away.filesError}
              onRefreshFiles={onRefreshFiles}
              showSystemFiles={showSystemFiles}
              onToggleSystemFiles={onToggleSystemFiles}
              scopeDir={scopeDir}
              onClearScope={() => setScopeDir(null)}
              openPaths={tabs.openPaths}
              activePath={selectedFile}
              onFileClick={tree.onOpen}
              onFileDoubleClick={(path) => { tabs.openFile(path, { pin: true }); void cache.fetchBody(path).catch(() => {}); }}
              onOpenFromKeyboard={tree.onOpen}
              onEscape={() => (selection.selectMode ? selection.exitSelectMode() : setTreeOpen(!narrow))}
              onAddContext={onAddContext}
              setContextMenu={setContextMenu}
              activeContextPath={contextMenu?.filePath ?? null}
              readOnly={readOnly}
              uploadDisabled={uploadProgress !== null || uploadSaving}
              onUpload={() => fileInputRef.current?.click()}
              onCancelUpload={uploadProgress !== null ? cancelUpload : null}
              previews={previews.previews}
              onOpenPreview={openPreviewTab}
              pinned={pinned}
              onOpenWorkspaceSettings={settingsWorkspace ? () => { cancelPending(); setWorkspaceSettingsOpen(true); } : null}
              onOpenSettings={openSettings ? () => { cancelPending(); openSettings(); } : null}
              filesRestoreIncomplete={filesRestoreIncomplete}
              truncatedAt={filesTruncated ? files.length : null}
              overlay={narrow}
              full={treeFull}
              onDismissOverlay={() => setTreeOpen(false)}
            />
          )}
          </AnimatePresence>
          )}
        </div>

      <input ref={fileInputRef} type="file" className="hidden" onChange={handleFileInputChange} />

      {settingsWorkspace && (
        <WorkspaceSettingsHost open={workspaceSettingsOpen} workspaceId={settingsWorkspace.workspace_id}
          workspaceName={settingsWorkspace.name} onClose={() => setWorkspaceSettingsOpen(false)} />
      )}

      {contextMenu && (
        <FileContextMenu
          menu={contextMenu}
          onAction={handleContextMenuAction}
          onClose={() => setContextMenu(null)}
          canAddContext={!!onAddContext}
          canDownload={canDownload}
          // The copy is made from the bytes a download gives.
          canSaveToDrive={!!driveLauncher && canDownload}
          downloadState={contextMenuDownloadState}
          selectedCount={selection.selectedPaths.has(contextMenu.filePath) ? selection.selectedPaths.size : 0}
        />
      )}

      {selectedFile && exportModalOpen && (
        <Suspense fallback={null}>
          <ExportPreviewModal
            open={exportModalOpen}
            onOpenChange={setExportModalOpen}
            content={fileContent ?? ''}
            fileName={selectedFile}
            workspaceId={workspaceId}
            readFileFullFn={readFileFullFn}
          />
        </Suspense>
      )}
      {fileComments.dialog}
      {saveToDrive && (
        <Suspense fallback={null}>
          <SaveToDrive
            name={saveToDrive.split('/').pop() || saveToDrive}
            // The bytes a download gives, whatever the file is.
            read={async () => (await downloadFileAsArrayBufferFn(workspaceId, saveToDrive)).buffer}
            onClose={() => setSaveToDrive(null)}
            onOpenFolder={openDriveFolder}
          />
        </Suspense>
      )}
    </div>
    {/* Outside the panel's root: its key handler would otherwise read the
        dialog's Escape, which React bubbles out of the portal, as its own. */}
    {confirmDialog}
    </RouteLeaveGuardContext>
  );
}

/**
 * One mount per workspace. A host points its panel at another workspace while
 * it is up, and everything the panel holds by path (the files picked for a
 * delete, the tree's search and folder, a page count) names a different file
 * there. What runs on past the switch is held here.
 */
function FilePanel(props: FilePanelProps): React.ReactElement {
  const work = usePanelWork();
  return <WorkspacePanel key={props.workspaceId} work={work} {...props} />;
}

export default FilePanel;
export type { PanelTarget } from './filePanel/types';
export { SYSTEM_DIR_PREFIXES } from './filePanel/fileMeta';
// eslint-disable-next-line react-refresh/only-export-components
export { categorizeFileError } from './filePanel/fileErrors';
export { FileErrorDisplay } from './filePanel/fileErrors';
