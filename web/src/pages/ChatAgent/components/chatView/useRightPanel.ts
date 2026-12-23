import React, { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react';
import type { Dispatch, SetStateAction } from 'react';
import { useLocation, useNavigate } from 'react-router';
import { appendPathSuffix, getPreviewUrl, previewFailure } from '../../utils/api';
import { getShareLink, parseShareLinkHref } from '../../utils/api/shareLinks';
import { desktop } from '@/lib/desktop';
import { opensShareLinksInPanel } from '@/lib/shareLinkOpen';
import type { ComputerFolders } from '../../utils/agentPaths';
import { collectRecentWritePaths, collectWriteLog } from '../../utils/fileRefResolver';
import { useServerPacks } from '@/hooks/useServerPacks';
import { useStableHandler } from '@/hooks/useStableHandler';
import { commentTargetKind } from '../artifactComments/commentTargets';
import { clampPanelWidth as clampPanelWidthUtil } from '@/lib/panelUtils';
import type { Computer } from '@/types/api';
import type { LinkActions } from '../../contexts/LinkActionsContext';
import { targetKindName, type ChatTabSpec, type PackTarget, type TabKindName, type ToolTabSpec, type UnsequencedTarget } from '../filePanel/types';
import { packTabView, tabForRoute } from '../filePanel/tabViews';
import type { PreviewData } from '../../hooks/utils/types';
import { readArtifactCommentReply, type ArtifactCommentRef } from '../artifactComments/artifactCommentReply';
import { useDriveCommentOpener } from '../artifactComments/driveCommentOpener';
import { NO_TRANSCRIPTS, useToolCallLookup, type LaneTranscript, type TranscriptMessage } from './toolCallLookup';
import { DEFAULT_PANEL_WIDTH, detailPanelWidth } from '../filePanel/detailWidth';
import { panelWidthFor, panelWidthKind, readKeptWidths, saveKeptWidths, withKeptWidth, type PanelTabKind } from '../filePanel/panelWidths';
import { usePanelAsks, usePanelLinkOpen, usePanelOpen } from './usePanelLinks';
import { driveRouteLocation } from '../../utils/agentArtifactRouting';
import { DRIVE_ROUTE, type DriveLocation } from '@/lib/driveLinks';
import { useDeepLink, useFileDeepLink } from './useFileDeepLink';
import { useChatBrowser } from './useChatBrowser';
import { showsLiveInStatus } from '../toolDisplayConfig';

export { nextPanelOverride } from './usePanelLinks';

// Held for a shortcut or a modified click; no intent of their own.
const MODIFIER_KEYS = new Set(['Shift', 'Control', 'Alt', 'Meta']);

/** Right-panel controller (carved out of ChatView, 5.9c): panel type/width,
 * target routing, tool-call detail, multi-port preview resolution,
 * divider drag, sources provenance, and mobile back-gesture integration. */
export function useRightPanel({
  isMobile,
  workspaceId,
  folders = null,
  threadId,
  isActive,
  containerRef,
  setFilePanelWorkspaceId,
  filePanelWorkspaceId = null,
  messages,
  subagentTranscripts = NO_TRANSCRIPTS,
  watching = false,
  computer = null,
  shared = false,
  browserOn = false,
}: {
  isMobile: boolean;
  workspaceId: string;
  /** The chat's computer, which decides whether it has a browser to show. */
  computer?: Computer | null;
  /** The workspace is shared with the reader, who is not sent its computer. */
  shared?: boolean;
  /** Whether Browser is enabled for the reader. */
  browserOn?: boolean;
  /** The workspace's folder, those a rename moved it out of, which older
   *  turns' paths still name, and the other workspaces on its computer. */
  folders?: ComputerFolders | null;
  /** The conversation a page opened from here (a chart's market page) resumes. */
  threadId?: string | null;
  isActive: boolean;
  containerRef: React.RefObject<HTMLDivElement | null>;
  setFilePanelWorkspaceId: Dispatch<SetStateAction<string | null>>;
  /** The cross-workspace override the panel shows (usePanelFiles). */
  filePanelWorkspaceId?: string | null;
  messages: readonly TranscriptMessage[];
  /** Each subagent's own messages and lane, so a tool row clicked in its transcript resolves too. */
  subagentTranscripts?: readonly LaneTranscript[];
  /** A market watch is running, so a watch call's row opens its live Status tab. */
  watching?: boolean;
}) {
  const location = useLocation();
  const navigate = useNavigate();

  const {
    panelTarget,
    askPanel,
    askCount,
    handleTargetHandled,
    handleTargetMemoryHandled,
    handleFilesLeaveGuardChange,
    leaveFiles,
  } = usePanelAsks();

  const isDraggingRef = useRef(false);
  const [isDragging, setIsDragging] = useState(false);
  // True for exactly one render after drag ends — forces transition duration:0
  // so Framer Motion jumps to the final width instead of animating from pre-drag.
  // State, not a ref read in render: it is a render input, and a render has to
  // follow it back to false so the next close or resize animates again.
  const [dragJustEnded, setDragJustEnded] = useState(false);
  // Armed for the duration of a divider drag; unmount mid-drag would otherwise
  // strand document listeners, app-wide col-resize/no-select body styles, and
  // pointer-events:none on every iframe.
  const dragCleanupRef = useRef<(() => void) | null>(null);
  useEffect(() => () => dragCleanupRef.current?.(), []);

  // Right panel management - can show 'file', 'detail', 'preview', or null
  // (closed). 'detail' and 'preview' are the mobile sheets; the desktop column
  // shows a tool result or a running app as a tab of the file view.
  const [rightPanelType, setRightPanelType] = useState<'file' | 'detail' | 'preview' | null>(null);

  // Expanded, the file panel lies over the whole view, for what wants the
  // width: a spreadsheet, a deck, a long report. Closing the panel ends it, so
  // a file opened from the chat later opens beside the chat. Mobile shows the
  // panel over the chat already and offers no toggle.
  const [expanded, setExpanded] = useState(false);
  if (expanded && rightPanelType !== 'file') setExpanded(false);
  const panelExpanded = expanded && !isMobile;
  const handleTogglePanelExpanded = useCallback(() => setExpanded((v) => !v), []);

  // What the file panel has in front, reported by the panel as it changes.
  const [activeTabKind, setActiveTabKind] = useState<TabKindName | null>(null);
  const handleActiveTabKindChange = useCallback((kind: TabKindName | null) => setActiveTabKind(kind), []);
  // Mobile-sheet-only preview state. On desktop a running app is a tab in the
  // file panel, which mints and refreshes its own URL; the bottom sheet has no
  // tab strip, shows one app at a time, and keeps this Map keyed by port in a
  // ref (non-active updates don't re-render) with the derived previewData
  // driving the sheet. resolvePreviewUrl/resolveAndSetPreview,
  // handleClosePreview and handleRefreshPreview below all serve this sheet.
  const previewMapRef = useRef<Map<number, PreviewData>>(new Map());
  const activePreviewPortRef = useRef<number | null>(null);
  const reloadCounterRef = useRef(0);
  // The latest `/a/` link click, advanced again by any input after it. A
  // lookup does not ask the panel, so a newer input is told apart here, and an
  // open nobody clicked (the stream's) by `askCount`, or on the mobile sheet by
  // advancing this too.
  const shareLinkClickRef = useRef(0);
  const [previewData, setPreviewData] = useState<PreviewData | null>(null);
  const panelWrapperRef = useRef<HTMLDivElement>(null);

  // Clear preview cache and cross-workspace state when workspace changes to avoid leaking old workspace data.
  useEffect(() => {
    previewMapRef.current.clear();
    activePreviewPortRef.current = null;
    setPreviewData(null);
    setFilePanelWorkspaceId(null);
  }, [workspaceId, setFilePanelWorkspaceId]);

  // What the mobile detail sheet shows; on desktop these land as tabs instead.
  // A tool call is held by id and read live below, like a tab holds it.
  const [detailTarget, setDetailTarget] = useState<ToolTabSpec | null>(null);

  // The kind of tab the panel is sized for: what is landing, else what is in
  // front. It outlives a close, so the header's toggle reopens at its width.
  const [widthKind, setWidthKind] = useState<PanelTabKind | null>(null);
  // The widths dragged per kind of tab, and the width the last tool result
  // asked for, which differs call by call.
  const [keptWidths, setKeptWidths] = useState(readKeptWidths);
  const [detailWidth, setDetailWidth] = useState(DEFAULT_PANEL_WIDTH);
  const [containerWidth, setContainerWidth] = useState(() => window.innerWidth);
  // The panel stands at its kind's width (`panelWidths`), held to the
  // container as it is now: a window made narrower squeezes it and one made
  // wide again gives it back. A running app or a chart asks for a higher cap,
  // which the divider holds rather than snapping back on the first pixel. A
  // chart's floor stops the divider too, since below it the toolbar collides;
  // the container's cap still wins on a screen too narrow for both.
  const { width: chosenWidth, maxRatio: panelMaxRatio, minWidth: panelMinWidth } = panelWidthFor(widthKind, keptWidths, detailWidth);
  const rightPanelWidth = clampPanelWidthUtil(chosenWidth, containerWidth, panelMaxRatio);

  useLayoutEffect(() => {
    const el = containerRef.current;
    if (!el) return;
    const measure = () => {
      if (el.offsetWidth > 0) setContainerWidth(el.offsetWidth);
    };
    measure();
    if (typeof ResizeObserver === 'undefined') return;
    const observer = new ResizeObserver(measure);
    observer.observe(el);
    return () => observer.disconnect();
  }, [containerRef]);

  // The panel moves to the width of the tab in front whenever that changes,
  // by a click on a tab or a strip restored, narrower as well as wider,
  // applied in the render that brings the tab. Change is told by the front
  // kind last seen, not by `widthKind`: a landing sets that ahead of the
  // panel's report, which arrives after paint, and comparing against it
  // would put back the old tab's width meanwhile. A close reports no tab and
  // changes nothing, so the strip it reopens on finds its kind still seen.
  const [frontSeen, setFrontSeen] = useState<TabKindName | null>(null);
  if (activeTabKind && activeTabKind !== frontSeen) {
    setFrontSeen(activeTabKind);
    setWidthKind(activeTabKind);
  }

  // Handle drag panel width: direct DOM manipulation for smooth, jank-free resize.
  // React state is only updated once on mouseup; during drag we bypass React/Framer.
  const handleDividerMouseDown = useCallback((e: React.MouseEvent) => {
    e.preventDefault();
    isDraggingRef.current = true;
    setIsDragging(true);
    const startX = e.clientX;
    const startWidth = rightPanelWidth;
    const containerW = containerWidth;
    const maxRatio = panelMaxRatio;
    const minWidth = panelMinWidth;

    // Immediately disable pointer events on iframes to prevent them from
    // capturing mouse events during resize (can't wait for React re-render).
    const iframes = containerRef.current?.querySelectorAll('iframe');
    iframes?.forEach(iframe => { (iframe as HTMLIFrameElement).style.pointerEvents = 'none'; });

    // Grab DOM elements for direct manipulation (no React re-renders during drag)
    const wrapperEl = panelWrapperRef.current;
    const innerEl = wrapperEl?.querySelector<HTMLElement>('[data-panel-inner]');
    let currentWidth = startWidth;
    let moved = false;

    const onMouseMove = (moveEvent: MouseEvent) => {
      if (!isDraggingRef.current) return;
      moved = true;
      const delta = startX - moveEvent.clientX;
      // The floor goes in before the clamp so the container's cap still wins.
      currentWidth = clampPanelWidthUtil(Math.max(startWidth + delta, minWidth), containerW, maxRatio);
      if (wrapperEl) wrapperEl.style.width = `${currentWidth}px`;
      if (innerEl) innerEl.style.width = `${currentWidth}px`;
    };

    // Hoisted declarations: teardown and onMouseUp reference each other.
    function teardown() {
      dragCleanupRef.current = null;
      isDraggingRef.current = false;
      iframes?.forEach(iframe => { (iframe as HTMLIFrameElement).style.pointerEvents = ''; });
      document.removeEventListener('mousemove', onMouseMove);
      document.removeEventListener('mouseup', onMouseUp);
      document.body.style.cursor = '';
      document.body.style.userSelect = '';
    }

    function onMouseUp() {
      // Flag ensures the next render uses duration:0 so Framer doesn't
      // animate from the stale pre-drag width to the final width.
      setDragJustEnded(true);
      // Mouseup renders synchronously, so the frame after it has the final
      // width committed and later changes animate again.
      requestAnimationFrame(() => setDragJustEnded(false));
      setIsDragging(false);
      // Only a drag sets a width: the width shown is held to the container,
      // so a click on the divider would keep the squeezed width as the one a
      // wider window gives back. Kept at least at the floor, for the same
      // reason. The width is the reader's for this kind of tab from now on.
      if (moved) {
        const width = Math.max(currentWidth, minWidth);
        const kind = panelWidthKind(widthKind);
        if (kind === 'detail') {
          setDetailWidth(width);
        } else {
          // Merged onto what is stored, which another chat view may have
          // saved since this one read it.
          const kept = withKeptWidth(readKeptWidths(), kind, width);
          setKeptWidths(kept);
          saveKeptWidths(kept);
        }
      }
      teardown();
    }

    document.body.style.cursor = 'col-resize';
    document.body.style.userSelect = 'none';
    document.addEventListener('mousemove', onMouseMove);
    document.addEventListener('mouseup', onMouseUp);
    dragCleanupRef.current = teardown;
  }, [rightPanelWidth, panelMaxRatio, containerWidth, containerRef, panelMinWidth, widthKind]);

  // Push a sentinel history entry when a panel opens so that the browser back
  // gesture closes the panel instead of navigating away from ChatView.
  //
  // Key: we use raw pushState (not React Router's navigate) and CLONE the
  // current history.state so React Router's idx/key tracking stays intact.
  // When the sentinel is popped, RR sees delta=0 and bails out — no re-render,
  // no route change, no flicker. Only our popstate handler fires to close the panel.
  //
  // Programmatic history.back() (explicit close) does NOT trigger iOS's visual
  // page transition — only the edge swipe gesture does.
  const panelHistoryPushedRef = useRef(false);

  const pushPanelHistory = useCallback(() => {
    if (!isMobile || panelHistoryPushedRef.current) return;
    panelHistoryPushedRef.current = true;
    window.history.pushState(
      { ...window.history.state, _panelSentinel: true },
      '',
      window.location.href,
    );
  }, [isMobile]);

  const popPanelHistory = useCallback(() => {
    if (!isMobile || !panelHistoryPushedRef.current) return;
    panelHistoryPushedRef.current = false;
    // A navigation since (a search's hit) has its own entry on top, which
    // going back would undo. The panel's stays beneath it, where one Back
    // press changes nothing.
    if (window.history.state?._panelSentinel) window.history.back();
  }, [isMobile]);

  const closeOverlay = useCallback(() => {
    setRightPanelType(null);
    setDetailTarget(null);
    setPreviewData(null);
    popPanelHistory();
  }, [popPanelHistory]);

  /** The panel, or on a phone a sheet, lies over the chat. */
  const chatCovered = isMobile ? rightPanelType !== null : panelExpanded;
  /** Takes away what lies over the chat: on a phone the panel or sheet,
   *  asking first for a draft in it, and on a desktop the panel's expansion. */
  const uncoverChat = useCallback(() => {
    if (isMobile) leaveFiles(closeOverlay);
    else setExpanded(false);
  }, [isMobile, leaveFiles, closeOverlay]);

  // Listen for popstate — close panel if our sentinel was popped by back gesture
  useEffect(() => {
    if (!isMobile) return;
    const onPopState = () => {
      if (!panelHistoryPushedRef.current) return;
      // Closing unmounts the Files panel and its drafts, so the gesture asks as
      // the other exits do. The gesture has already popped the sentinel, so
      // while the ask is open the sentinel goes back: a declined ask keeps the
      // panel with a back entry to close it, where otherwise the next back
      // would leave the page. An accepted one pops it again on the way out.
      panelHistoryPushedRef.current = false;
      let left = false;
      leaveFiles(() => {
        left = true;
        closeOverlay();
      });
      if (!left) pushPanelHistory();
    };
    window.addEventListener('popstate', onPopState);
    return () => window.removeEventListener('popstate', onPopState);
  }, [isMobile, leaveFiles, pushPanelHistory, closeOverlay]);

  // Clean up sentinel on unmount (e.g. navigating away with panel still open).
  // Use replaceState to silently neutralize the sentinel instead of history.back(),
  // which would fire a popstate after our listener is already cleaned up and could
  // cause React Router to navigate backward unexpectedly.
  useEffect(() => {
    return () => {
      if (panelHistoryPushedRef.current) {
        panelHistoryPushedRef.current = false;
        const state = window.history.state;
        if (state?._panelSentinel) {
          window.history.replaceState(
            { ...state, _panelSentinel: undefined },
            '',
            window.location.href,
          );
        }
      }
    };
  }, []);

  // What this controller reads a tool call through: remade per transcript
  // change and read at render, so the mobile sheet and a click see the call as
  // it is now (see useToolCallLookup for why a click-time copy would not do).
  const getToolCallProcess = useToolCallLookup(messages, subagentTranscripts);
  // Read when a tool lands, so the landing keeps its identity as the
  // transcript streams and the openers built on it do too.
  const toolWidth = useStableHandler(({ toolCallId, agentId }: ToolTabSpec) =>
    detailPanelWidth(getToolCallProcess(toolCallId, agentId) ?? null));

  /**
   * The one landing for everything the right panel is pointed at: stamps the
   * ask's `seq`, sizes the panel, opens it on the file view and arms the mobile
   * back gesture. The panel opens, or moves, straight to the width of what
   * lands rather than waiting for the tab to report itself; a tool result is
   * sized for what its record holds, and for one whose record is gone (a
   * regenerated turn), for the note its tab shows instead.
   */
  const landInFilePanel = useCallback((target: UnsequencedTarget) => {
    askPanel(target);
    const kind = targetKindName(target);
    if (panelWidthKind(kind) === 'detail') {
      setDetailWidth(target.kind === 'tool' ? toolWidth(target) : DEFAULT_PANEL_WIDTH);
    }
    setWidthKind(kind);
    setRightPanelType('file');
    pushPanelHistory();
  }, [askPanel, pushPanelHistory, toolWidth]);

  const openInPanel = usePanelOpen({
    workspaceId,
    override: filePanelWorkspaceId,
    setOverride: setFilePanelWorkspaceId,
    land: landInFilePanel,
    leave: leaveFiles,
  });
  const handleOpenFileFromChat = usePanelLinkOpen(openInPanel, folders);

  const handleOpenChat = useCallback((request: ChatTabSpec | (() => ChatTabSpec | null)) => {
    openInPanel(() => {
      const chat = typeof request === 'function' ? request() : request;
      return chat && { kind: 'chat', ...chat };
    });
  }, [openInPanel]);

  // A turn's sources open as a tab of the file view, one per turn; the tab
  // reads its live records through `transcript`.
  const handleOpenSourcesFromChat = useCallback((messageId: string) => {
    landInFilePanel({ kind: 'sources', messageId });
  }, [landInFilePanel]);

  // Opens the Status tab (live market watch) from the persistent chip; the
  // tab reads the live watch state from `marketWatch`.
  const handleOpenStatusFromChat = useCallback(() => {
    landInFilePanel({ kind: 'status' });
  }, [landInFilePanel]);

  // The file panel reads the transcript through a subscription instead: a
  // tool or sources tab follows its records, and the changed-file dot the
  // write log, without the panel rendering on every streamed chunk. Only the
  // workspace's own folders place what it wrote, so a refreshed list of its
  // siblings does not remake the log.
  const dirName = folders?.dirName;
  const previousDirNames = folders?.previousDirNames;
  const rootDir = folders?.rootDir;
  const otherRoots = folders?.otherRoots;
  const writeScope = useMemo(
    () => ({ dirName, previousDirNames, rootDir, otherRoots }),
    [dirName, previousDirNames, rootDir, otherRoots],
  );
  const collectWrites = useCallback(
    (msgs: readonly TranscriptMessage[]) => collectWriteLog(msgs, writeScope),
    [writeScope],
  );

  // The mobile sheet's tool call comes through the lookup above, not through
  // `transcript`: the store publishes after the commit, so a subscription here
  // would render ChatView a second time for every change to the call.
  const detailToolCall = detailTarget ? getToolCallProcess(detailTarget.toolCallId, detailTarget.agentId) ?? null : null;

  // Read at click time rather than derived per render: the file panel only
  // needs this thread's Write/Edit paths when it resolves a reference, and a
  // memo over `messages` would rebuild on every streamed chunk.
  const getRecentWritePaths = useStableHandler(
    () => collectRecentWritePaths(messages, writeScope),
  );

  // The ?file= link opens the file panel at that file. Only the visible
  // ChatView reads it (ChatAgent keeps cached hidden instances).
  useFileDeepLink(isActive, workspaceId, handleOpenFileFromChat);

  // Resolve preview URL: always pass command so the backend can start the
  // server if the port is idle (common for history sessions where the
  // original server process is long gone).  The backend skips the start
  // when the port is already listening, so this is safe for live sessions.
  const resolvePreviewUrl = useCallback(async (wid: string, port: number, command?: string): Promise<string> => {
    try {
      const result = await getPreviewUrl(wid, port, command);
      return result.url;
    } catch (err: unknown) {
      const status = (err as { response?: { status?: number } })?.response?.status;
      if (status === 503 && command) {
        // Sandbox was stopped — retry (may trigger workspace start)
        const result = await getPreviewUrl(wid, port, command);
        return result.url;
      }
      throw err;
    }
  }, []);

  // Resolve a preview URL and update the Map entry for this port. Only syncs
  // to render state if this port is still active.
  const resolveAndSetPreview = useCallback((wid: string, port: number, command?: string, pathSuffix?: string) => {
    resolvePreviewUrl(wid, port, command)
      .then((baseUrl: string) => {
        const entry = previewMapRef.current.get(port);
        if (entry?.workspaceId !== wid) return;
        const url = appendPathSuffix(baseUrl, pathSuffix ?? entry.path);
        const updated = { ...entry, url, loading: false, error: undefined };
        previewMapRef.current.set(port, updated);
        if (activePreviewPortRef.current === port) setPreviewData(updated);
      })
      .catch((err: unknown) => {
        const entry = previewMapRef.current.get(port);
        if (entry?.workspaceId !== wid) return;
        const updated = { ...entry, url: '', loading: false, error: previewFailure(err) };
        previewMapRef.current.set(port, updated);
        if (activePreviewPortRef.current === port) setPreviewData(updated);
      });
  }, [resolvePreviewUrl]);

  /**
   * Show a running app. On desktop it lands as a tab in the file panel beside
   * the files it serves; the panel mints and refreshes its URL from there, so
   * nothing is resolved here. Mobile keeps the bottom sheet. An app in a
   * sibling (`data.workspaceId`) runs there and is asked for there.
   */
  const handleOpenPreview = useCallback((data: PreviewData) => {
    const appWorkspaceId = data.workspaceId ?? workspaceId;
    if (!isMobile) {
      openInPanel(
        { kind: 'preview', port: data.port, title: data.title, path: data.path, command: data.command },
        appWorkspaceId,
      );
      return;
    }
    // The sheet takes no ask, so an app opened on it, the stream's included,
    // gives a pending link its notice here.
    shareLinkClickRef.current += 1;
    // Each entry names its workspace, so a URL minted for one never lands on
    // another's app on the same port.
    const entry = { ...data, workspaceId: appWorkspaceId ?? undefined };
    previewMapRef.current.set(data.port, entry);
    activePreviewPortRef.current = data.port;
    setPreviewData(entry);
    setRightPanelType('preview');
    pushPanelHistory();
    // If opened with loading state (no URL yet), resolve via authenticated endpoint
    if (data.loading && !data.url && appWorkspaceId) {
      resolveAndSetPreview(appWorkspaceId, data.port, data.command, data.path);
    }
  }, [isMobile, openInPanel, pushPanelHistory, workspaceId, resolveAndSetPreview]);

  const { viewFor: browserViewFor, handleBrowserUse, openInBrowser } = useChatBrowser({
    workspaceId, threadId: threadId ?? null, computer, shared, browserOn, isMobile, panelOpen: rightPanelType === 'file',
    filePanelWorkspaceId, setFilePanelWorkspaceId, askPanel, land: landInFilePanel, leave: leaveFiles,
  });

  /**
   * An `/a/` link in a reply, opened as the panel tab its item already has:
   * the app on its port at the page the link names, or the file. Desktop shell
   * only, by the user's setting; the browser keeps its new tab. A code that is
   * not the user's, or that no longer resolves, goes to the browser as the
   * link would have.
   */
  const handleOpenShareLink = useCallback((href: string): boolean => {
    const target = parseShareLinkHref(href);
    if (!target || !workspaceId || !opensShareLinksInPanel()) return false;
    const click = ++shareLinkClickRef.current;
    const asked = askCount();
    // Any input after the click is a newer intent than the link: a tab picked,
    // a sheet opened, the panel closed. Most of those never ask the panel, so
    // the window hears them instead.
    const supersede = (e: Event) => {
      if (e instanceof KeyboardEvent && MODIFIER_KEYS.has(e.key)) return;
      shareLinkClickRef.current += 1;
    };
    window.addEventListener('pointerdown', supersede, true);
    window.addEventListener('keydown', supersede, true);
    const superseded = () => click !== shareLinkClickRef.current || askCount() !== asked;
    getShareLink(target.code)
      .then((link) => {
        if (superseded()) return;
        // A report-back carries an analyst's links into Home: each opens in
        // the workspace it lives in, shown in this panel.
        const sibling = link.workspace_id !== workspaceId ? link.workspace_id : undefined;
        if (link.kind === 'app') {
          // Always a page, the root as `/`: no path keeps the page a tab
          // already on this port shows.
          const page = target.path ?? link.path ?? '';
          handleOpenPreview({
            url: '',
            port: link.port,
            title: link.title ?? undefined,
            path: `/${page.replace(/^\/+/, '')}`,
            loading: true,
            reloadToken: ++reloadCounterRef.current,
            workspaceId: sibling,
          });
        } else if (link.kind === 'file') {
          handleOpenFileFromChat(link.path, sibling);
        }
      })
      // The click's gesture is spent by now, so the shell is asked directly
      // rather than through a window.open it may treat as a popup. It opens
      // absolute URLs only, and a link may be relative.
      .catch(() => {
        if (superseded()) return;
        const url = new URL(href, window.location.origin).href;
        if (desktop?.openExternal) void desktop.openExternal(url);
        else window.open(url, '_blank', 'noopener,noreferrer');
      })
      .finally(() => {
        window.removeEventListener('pointerdown', supersede, true);
        window.removeEventListener('keydown', supersede, true);
      });
    return true;
  }, [workspaceId, askCount, handleOpenPreview, handleOpenFileFromChat]);

  // A lookup still pending when its thread is left must not open a tab or hand
  // the browser a link. A cached view is left by going inactive, any other by
  // unmounting, and a view moved to another workspace leaves this one's links
  // behind; each runs this cleanup.
  useEffect(() => () => { shareLinkClickRef.current += 1; }, [isActive, workspaceId]);

  // Packs can open their own app links beside the thread on desktop.
  const offered = useServerPacks();
  const handleOpenAppRoute = useCallback((route: string): boolean => {
    const target = !isMobile && tabForRoute(route, offered);
    if (target) {
      landInFilePanel(target);
      return true;
    }
    const loc = driveRouteLocation(route);
    if (loc) openInPanel({ kind: 'drive', loc });
    return loc !== null;
  }, [isMobile, offered, landInFilePanel, openInPanel]);

  // The ?drive= link opens the panel at a place in the person's Drive, spelled
  // as the Drive page's own query.
  const openDrivePlace = useCallback((place: string) => void handleOpenAppRoute(`${DRIVE_ROUTE}?${place}`), [handleOpenAppRoute]);
  useDeepLink('drive', isActive, openDrivePlace);

  // Whether the reader has a Drive, and how a thread opens, are the view's to add (ChatView).
  const linkActions = useMemo<Omit<LinkActions, 'drive' | 'openThread' | 'threads'>>(
    () => ({ openShareLink: handleOpenShareLink, openAppRoute: handleOpenAppRoute, openInBrowser }),
    [handleOpenShareLink, handleOpenAppRoute, openInBrowser],
  );

  // The sheets are the only surfaces that show a `preview` or `detail` panel
  // type; the desktop column shows a running app or a tool result as a Files
  // tab and renders nothing for those types. A viewport that widens with a
  // sheet open would otherwise leave an empty column, so what it was showing
  // lands as a tab instead.
  const wasMobile = useRef(isMobile);
  useEffect(() => {
    const widened = wasMobile.current && !isMobile;
    wasMobile.current = isMobile;
    if (!widened) return;
    if (rightPanelType === 'detail') {
      setDetailTarget(null);
      if (detailTarget) landInFilePanel({ kind: 'tool', ...detailTarget });
      else setRightPanelType(null);
      return;
    }
    if (rightPanelType !== 'preview') return;
    const data = previewData;
    activePreviewPortRef.current = null;
    if (!data) {
      setRightPanelType(null);
      return;
    }
    // Through the opener, so the panel shows the workspace the app runs in,
    // a sibling's for an `/a/` link, before it mints the tab's URL.
    handleOpenPreview(data);
  }, [isMobile, rightPanelType, previewData, detailTarget, landInFilePanel, handleOpenPreview]);

  /** The page that shows a pack tab's view whole, with a way back to this
   *  chat, and on one of its comments when given; nothing for a kind with none. */
  const handleOpenPage = useCallback((target: PackTarget, commentId?: string) => {
    const url = packTabView(target.packKind)?.page?.(target.ask, {
      workspaceId,
      threadId: threadId && threadId !== '__default__' ? threadId : null,
      returnTo: location.pathname + location.search,
      commentId,
    });
    if (url) navigate(url);
  }, [workspaceId, threadId, location.pathname, location.search, navigate]);

  /**
   * Show a pack's tab (a live chart). On desktop it lands as a tab in the file
   * panel beside the files it is about. Mobile has no tab strip and goes to
   * the kind's own page instead. A kind this build does not carry opens nothing.
   */
  const handleOpenPackTab = useCallback((target: PackTarget) => {
    const view = packTabView(target.packKind);
    if (!view) return;
    if (isMobile) {
      handleOpenPage(target);
      return;
    }
    landInFilePanel(target);
  }, [isMobile, handleOpenPage, landInFilePanel]);

  // A Drive file's comment opens where a Drive link does: in the panel's Drive tab, kept.
  const placeDriveComment = useCallback(
    (loc: DriveLocation) => openInPanel({ kind: 'drive', loc, pin: true }),
    [openInPanel],
  );
  const openDriveComment = useDriveCommentOpener(placeDriveComment);
  /** Opens a file beside the chat on one of its comments, a pack's kind of
   *  target on one of its in the tab the pack names (a chart's), or the
   *  panel's Drive tab on a Drive file's. A workspace file's path is its own
   *  in its workspace, so it is not read against an open file. A phone has no
   *  tab strip: a pack's target opens on its kind's page (a chart on the
   *  market page, at the symbol and timeframe the comment is on). */
  const handleOpenArtifactComment = useCallback((ref: ArtifactCommentRef) => {
    if (ref.kind === 'drive') {
      openDriveComment(ref);
      return;
    }
    const { workspaceId: fileWorkspaceId, kind, path, commentId } = ref;
    if (!path) return;
    const sibling = fileWorkspaceId && fileWorkspaceId !== workspaceId ? fileWorkspaceId : undefined;
    if (kind !== 'file') {
      const target = commentTargetKind(kind);
      if (!target) return;
      const place = { path, workspaceId: fileWorkspaceId };
      const tab = isMobile ? target.opens(place) : target.opens(place, commentId);
      if (!tab || !packTabView(tab.packKind)) return;
      if (isMobile) handleOpenPage(tab, commentId);
      else landInFilePanel(tab);
      return;
    }
    handleOpenFileFromChat(path, sibling, undefined, { rooted: true, pin: true, comment: commentId });
  }, [workspaceId, handleOpenFileFromChat, isMobile, handleOpenPage, landInFilePanel, openDriveComment]);

  /**
   * Show a tool call's result. On desktop it lands as a tab in the file panel
   * beside the files the call produced, sized for what it holds. Mobile keeps
   * the bottom sheet. A published app opens as a preview instead, and a reply
   * to a file comment opens the file on that comment.
   */
  const handleToolCallDetailClick = useCallback((toolCallId: string, agentId?: string) => {
    const toolCallProcess = getToolCallProcess(toolCallId, agentId);
    if (!toolCallProcess) {
      // A row whose record has left the transcript (a regenerated turn). The
      // tab says so in its body; the sheet has nothing to show for it.
      if (!isMobile) landInFilePanel({ kind: 'tool', toolCallId, agentId });
      return;
    }
    const artifact = toolCallProcess.toolCallResult?.artifact as Record<string, unknown> | undefined;
    // A reply to a file comment opens the file on that comment.
    const reply = readArtifactCommentReply(artifact);
    if (reply) {
      handleOpenArtifactComment(reply);
      return;
    }
    if (artifact?.type === 'preview_url' && artifact.port && workspaceId) {
      const port = artifact.port as number;
      const title = artifact.title as string | undefined;
      const command = artifact.command as string | undefined;
      const path = artifact.path as string | undefined;
      const token = ++reloadCounterRef.current;
      // A cached entry seeds the title, command and path; the URL itself is
      // short-lived and re-minted, so the tab opens loading rather than on a
      // link that may have expired.
      const cached = previewMapRef.current.get(port);
      if (cached?.url && cached.workspaceId === workspaceId) {
        // Loading with no URL: handleOpenPreview resolves it on the sheet too.
        handleOpenPreview({ ...cached, url: '', loading: true, error: undefined, reloadToken: token, path });
        return;
      }
      // No cache: handleOpenPreview resolves (restarting the server if needed
      // via the 503 fallback) since loading=true and url=''
      handleOpenPreview({ url: '', port, title, command, path, loading: true, reloadToken: token });
      return;
    }
    // A call whose record is a frozen view of what the Status tab shows live
    // opens the tab while the thread still watches; once the watch has ended
    // the record is all there is to show.
    const liveCall = showsLiveInStatus(toolCallProcess.toolName ?? toolCallProcess.toolCall?.name, toolCallProcess.toolCall?.args);
    if (liveCall && watching) {
      landInFilePanel({ kind: 'status' });
      return;
    }
    if (!isMobile) {
      landInFilePanel({ kind: 'tool', toolCallId, agentId });
      return;
    }
    setDetailTarget({ toolCallId, agentId });
    setRightPanelType('detail');
    pushPanelHistory();
  }, [isMobile, getToolCallProcess, landInFilePanel, pushPanelHistory, workspaceId, handleOpenPreview, watching, handleOpenArtifactComment]);

  // Close the mobile detail sheet
  const handleCloseDetailPanel = useCallback(() => {
    setRightPanelType(null);
    setDetailTarget(null);
    popPanelHistory();
  }, [popPanelHistory]);

  // A sheet reads its call live, so a record that leaves the transcript under
  // it leaves the sheet open on nothing, with the back sentinel still pushed.
  useEffect(() => {
    if (isMobile && rightPanelType === 'detail' && !detailToolCall) handleCloseDetailPanel();
  }, [isMobile, rightPanelType, detailToolCall, handleCloseDetailPanel]);

  // Close preview panel (keep Map cache for instant reopen, but stop background state updates)
  const handleClosePreview = useCallback(() => {
    activePreviewPortRef.current = null;
    setRightPanelType(null);
    popPanelHistory();
  }, [popPanelHistory]);

  // Refresh preview: restart process + resolve fresh signed URL (force bypasses cache)
  const handleRefreshPreview = useCallback(async () => {
    const wid = previewData?.workspaceId ?? workspaceId;
    if (!previewData || !wid) return;
    // Capture values before async gap to avoid stale closure if user switches ports
    const { port, command, path } = previewData;
    const loadingEntry = { ...previewData, loading: true, error: undefined };
    previewMapRef.current.set(port, loadingEntry);
    setPreviewData(loadingEntry);
    try {
      const result = await getPreviewUrl(wid, port, command, true);
      const token = ++reloadCounterRef.current;
      const url = appendPathSuffix(result.url, path);
      const entry = previewMapRef.current.get(port);
      // Another workspace's app took the port meanwhile.
      if (entry && entry.workspaceId !== wid) return;
      const updated = { ...(entry ?? previewData), url, loading: false, reloadToken: token };
      previewMapRef.current.set(port, updated);
      if (activePreviewPortRef.current === port) setPreviewData(updated);
    } catch (e) {
      console.error('Failed to refresh preview:', e);
      const entry = previewMapRef.current.get(port);
      if (entry && entry.workspaceId !== wid) return;
      const updated = { ...(entry ?? previewData), loading: false, error: previewFailure(e) };
      previewMapRef.current.set(port, updated);
      if (activePreviewPortRef.current === port) setPreviewData(updated);
    }
  }, [previewData, workspaceId]);

  // Toggle file panel
  const handleToggleFilePanel = useCallback(() => {
    if (rightPanelType === 'file') {
      leaveFiles(() => {
        setRightPanelType(null);
        popPanelHistory();
      });
    } else {
      // The header's toggle is the view's own files; a sibling shown before
      // the panel closed was reached through a link, and the closed panel
      // holds no draft to lose.
      if (filePanelWorkspaceId) setFilePanelWorkspaceId(null);
      setRightPanelType('file');
      pushPanelHistory();
    }
  }, [rightPanelType, pushPanelHistory, popPanelHistory, leaveFiles, filePanelWorkspaceId, setFilePanelWorkspaceId]);

  return {
    activeTabKind,
    panelTarget,
    handleTargetHandled,
    handleTargetMemoryHandled,
    rightPanelType,
    setRightPanelType,
    rightPanelWidth,
    panelExpanded,
    handleTogglePanelExpanded,
    previewData,
    panelWrapperRef,
    isDragging,
    dragJustEnded,
    handleDividerMouseDown,
    popPanelHistory,
    handleOpenFileFromChat,
    handleOpenSourcesFromChat,
    handleOpenChat,
    handleOpenStatusFromChat,
    handleToolCallDetailClick,
    handleCloseDetailPanel,
    handleClosePreview,
    handleRefreshPreview,
    handleToggleFilePanel,
    handleFilesLeaveGuardChange,
    handleActiveTabKindChange,
    leaveFiles,
    chatCovered,
    uncoverChat,
    handleOpenPreview,
    handleBrowserUse,
    browserViewFor,
    linkActions,
    handleOpenArtifactComment,
    handleOpenShareLink,
    handleOpenPackTab,
    handleOpenPage,
    detailToolCall,
    collectWrites,
    getRecentWritePaths,
  };
}
