import { useEffect, useMemo, useRef, useState, type RefObject } from 'react';
import { useTranslation } from 'react-i18next';
import { useQuery } from '@tanstack/react-query';
import { ExternalLink, Maximize2, X } from 'lucide-react';
import { retryUnlessClientError } from '@/api/errors';
import { Loader } from '@/components/ui/loader';
import { BRAND_NAME } from '@/config/brand';
import { useTheme } from '@/contexts/ThemeContext';
import { useIsMobile } from '@/hooks/useIsMobile';
import { useLocale } from '@/hooks/useLocale';
import { useContainerWidth } from '@/hooks/useNarrowContainer';
import { registerAuthReset } from '@/lib/authResets';
import { detectedTimezone } from '@/lib/deviceTimezone';
import { queryKeys } from '@/lib/queryKeys';
import { readMcpAppPage, type McpAppPage, type McpAppSource } from '../../utils/api/mcpApps';
import { SOLE_FRAME_ATTR, WIDGET_FRAME_ATTR } from '../viewers/html/frameActivation';
import { readThemePalette } from '../viewers/html/frameTheme';
import { useViewportSize } from '../viewers/html/fullscreenSize';
import { SERVED_HTML_SANDBOX } from '../viewers/html/sandbox';
import { readWidgetStorage } from '../viewers/html/widgetStorage';
import { buildAppDocument } from './appDocument';
import { appNote, appSnapshot, styleVariables, type DisplayMode, type ShownCall } from './appProtocol';
import { useMessageActions } from '../messageList/MessageActionsContext';
import { useAppBridge, useLastSaved } from './useAppBridge';
import './mcpApp.css';

interface McpAppFrameProps {
  source: McpAppSource;
  call: ShownCall;
  /** The server's name as the card shows it. */
  name: string;
  /** The page could not be had: the card says so in its place. */
  onFailed: () => void;
}

const HEADER_HEIGHT = 36;
/** A page's height before it reports one, and the most the chat gives it. */
const COLD_HEIGHT = 360;
const MAX_HEIGHT = 4000;

/** How long a page may take to say it is ready. One that never does is shown as the plain row. */
const READY_MS = 30_000;

/** Each showing's last height, so a chat opened again keeps its place while the page loads. */
const heights = new Map<string, number>();
registerAuthReset(() => heights.clear());

const hostTheme = (theme: string) => (theme === 'light' ? 'light' : 'dark');
const readLook = (theme: string) => ({ theme: hostTheme(theme), styles: { variables: styleVariables(readThemePalette()) } });

/** The room the page has over the whole window, less a phone's safe areas and
 *  the link bar. Null until measured. */
function useRoom(ref: RefObject<HTMLElement | null>, active: boolean) {
  const [room, setRoom] = useState<{ width: number; height: number } | null>(null);
  useEffect(() => {
    const el = ref.current;
    if (!active || !el || typeof ResizeObserver === 'undefined') return;
    const seen = new ResizeObserver(() => setRoom({ width: el.clientWidth, height: el.clientHeight }));
    seen.observe(el);
    return () => seen.disconnect();
  }, [ref, active]);
  return room;
}

/**
 * A connector's page in the chat, and the same page over the whole window.
 *
 * It sits in a `<dialog>` that is opened in place for the chat and shown modal
 * for full screen: the top layer lifts it out without moving it in the
 * document, so the frame never reloads and nothing drawn in it is lost.
 */
export default function McpAppFrame({ source, call, name, onFailed }: McpAppFrameProps) {
  const { t } = useTranslation();
  const { onAppContext, widgetPrompts } = useMessageActions();
  const { theme } = useTheme();
  const locale = useLocale();
  const mobile = useIsMobile();
  const dialogRef = useRef<HTMLDialogElement>(null);
  const iframeRef = useRef<HTMLIFrameElement>(null);
  const slotRef = useRef<HTMLDivElement>(null);
  const stageRef = useRef<HTMLDivElement>(null);
  const [mode, setMode] = useState<DisplayMode>('inline');
  const [height, setHeight] = useState<number | null>(() => heights.get(call.id) ?? null);
  const [link, setLink] = useState<string | null>(null);
  const full = mode === 'fullscreen';

  const read = useQuery({
    queryKey: queryKeys.mcp.appPage(source.workspaceId, source.server, source.connector, call.uri),
    queryFn: () => readMcpAppPage(source, call.uri),
    staleTime: Infinity,
    retry: retryUnlessClientError,
  });
  // The page this card opened with, for as long as it is open. Any change to
  // a connector or a secret reads it again, and one changed or refused then
  // would take what the person has in it.
  const [page, setPage] = useState<McpAppPage | null>(null);
  if (!page && read.isSuccess && !read.isFetching) setPage(read.data);
  const failed = read.isError && !page;
  useEffect(() => {
    if (failed) onFailed();
  }, [failed, onFailed]);

  const storageId = `mcp-app:${call.id}`;
  // Seeded once per load: rebuilding it for a write would reload the page the
  // write came from.
  const saved = useLastSaved(storageId);
  const srcDoc = useMemo(() => page && saved && buildAppDocument(page, readWidgetStorage(storageId)), [page, saved, storageId]);

  const width = useContainerWidth(slotRef, 1);
  const viewport = useViewportSize(full);
  const room = useRoom(stageRef, full);
  // With its colors, which are the new theme's only once it is on the document.
  const [look, setLook] = useState(() => readLook(theme));
  useEffect(() => setLook((prev) => (prev.theme === hostTheme(theme) ? prev : readLook(theme))), [theme]);
  const hostContext = useMemo(() => ({
    ...look,
    availableDisplayModes: ['inline', 'fullscreen'],
    containerDimensions: full
      ? room ?? { width: viewport.width, height: viewport.height - HEADER_HEIGHT }
      : { width: width || undefined, maxHeight: MAX_HEIGHT },
    locale,
    timeZone: detectedTimezone() ?? undefined,
    platform: mobile ? 'mobile' : 'web',
    userAgent: BRAND_NAME,
  }), [look, full, room, viewport.width, viewport.height, width, locale, mobile]);

  const { ready, onLoad } = useAppBridge({
    iframeRef,
    source,
    call,
    tools: page?.tools ?? [],
    storageId,
    hostContext,
    mode,
    onMode: setMode,
    onHeight: (next) => {
      // Full screen, the page fills what it is given: its height there says
      // nothing about its place in the chat.
      if (full) return;
      const bounded = Math.min(next, MAX_HEIGHT);
      heights.set(call.id, bounded);
      setHeight(bounded);
    },
    onHeldLink: setLink,
    onContext: onAppContext && ((params) => {
      const note = appNote(params);
      onAppContext(storageId, note && appSnapshot(name, storageId, note));
    }),
    onMessage: (text, acted) => {
      const answer = acted ? widgetPrompts?.sendPrompt : widgetPrompts?.draftPrompt;
      if (!answer) return false;
      setMode('inline');
      answer(text, { widgetId: storageId, title: name, fromBox: appSnapshot(name, storageId, null) });
      return true;
    },
    onLeft: onFailed,
  });

  const waiting = !!srcDoc && !ready;
  useEffect(() => {
    if (!waiting) return;
    const timer = setTimeout(onFailed, READY_MS);
    return () => clearTimeout(timer);
  }, [waiting, onFailed]);

  useEffect(() => {
    const dialog = dialogRef.current;
    if (!dialog || !full) return;
    // An open dialog cannot be shown modal, so its plain opening ends first.
    dialog.removeAttribute('open');
    dialog.showModal();
    iframeRef.current?.focus();
    return () => {
      dialog.close();
      dialog.setAttribute('open', '');
    };
  }, [full]);

  return (
    <div ref={slotRef} className="mcp-app-slot" style={full ? { height: (height ?? COLD_HEIGHT) + HEADER_HEIGHT } : undefined}>
      <dialog
        ref={dialogRef}
        open
        role={full ? 'dialog' : 'group'}
        aria-label={name}
        className="mcp-app"
        data-full={full ? '' : undefined}
        data-bare={page?.border === false && !full ? '' : undefined}
        onCancel={(e) => {
          e.preventDefault();
          setMode('inline');
        }}
      >
        <div className="mcp-app-bar" style={{ height: HEADER_HEIGHT }}>
          <span className="mcp-app-name">{name}</span>
          <button
            type="button"
            className="mcp-app-toggle tap-target"
            aria-label={t(full ? 'chatView:chat.mcpApp.close' : 'chatView:chat.mcpApp.expand')}
            onClick={() => setMode(full ? 'inline' : 'fullscreen')}
          >
            {full ? <X className="h-4 w-4" /> : <Maximize2 className="h-3.5 w-3.5" />}
          </button>
        </div>
        <div ref={stageRef} className="mcp-app-stage" style={full ? undefined : { height: height ?? COLD_HEIGHT }}>
          {srcDoc && (
            <iframe
              ref={iframeRef}
              srcDoc={srcDoc}
              onLoad={onLoad}
              sandbox={SERVED_HTML_SANDBOX}
              allow={page && 'clipboardWrite' in page.permissions ? 'clipboard-write *; fullscreen *' : 'fullscreen *'}
              title={name}
              className="mcp-app-frame"
              // Focus the page takes by itself goes back to where the person
              // was typing. Over the whole window there is nowhere else to type.
              {...{ [full ? SOLE_FRAME_ATTR : WIDGET_FRAME_ATTR]: '' }}
            />
          )}
          {!ready && (
            <span className="mcp-app-loading">
              <Loader size={14} label={t('chatView:chat.mcpApp.loading', { name })} />
            </span>
          )}
        </div>
        {link && (
          <div className="mcp-app-link">
            <span className="truncate">{t('chatView:chat.mcpApp.wantsLink', { name, host: new URL(link).host })}</span>
            <a href={link} target="_blank" rel="noopener noreferrer" onClick={() => setLink(null)}>
              <ExternalLink className="h-3.5 w-3.5" />
              {t('chatView:chat.mcpApp.openLink')}
            </a>
            <button type="button" className="mcp-app-toggle tap-target" aria-label={t('chatView:chat.mcpApp.dismiss')} onClick={() => setLink(null)}>
              <X className="h-3.5 w-3.5" />
            </button>
          </div>
        )}
      </dialog>
    </div>
  );
}
