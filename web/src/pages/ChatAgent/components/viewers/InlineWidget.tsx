import { useCallback, useEffect, useEffectEvent, useMemo, useRef, useState, type CSSProperties, type ReactNode } from 'react';
import { createPortal } from 'react-dom';
import { registerAuthReset } from '@/lib/authResets';
import { Loader } from '@/components/ui/loader';
import { useContainerWidth } from '@/hooks/useNarrowContainer';
import ImageLightbox from '../ImageLightbox';
import { djb2 } from '@/lib/hash';
import { framePrompts, type WidgetPrompts } from '../../utils/widgetPrompt';
import { buildHtmlSrcDoc } from './html/buildHtmlSrcDoc';
import { useHtmlSandbox } from './html/useHtmlSandbox';
import FrameActionHint from './html/FrameActionHint';
import { useHtmlActions } from './html/useHtmlActions';
import { readWidgetStorage } from './html/widgetStorage';
import { inlineWorkspaceImages } from './html/widgetExport';
import { WIDGET_FRAME } from './html/sandbox';
import HtmlActionBar from './html/HtmlActionBar';
import HtmlFullscreenModal from './html/HtmlFullscreenModal';
import { expandedFrameStyle, fullscreenLayout, useViewportSize } from './html/fullscreenSize';
import type { FramePrompts } from './html/widgetProtocol';
import './InlineWidget.css';

interface InlineWidgetProps {
  html: string;
  title?: string;
  /** Inline data file contents — injected directly as __WIDGET_DATA__. */
  data?: Record<string, string>;
  /**
   * The widget's segment id, which its kept localStorage and the data its
   * prompt calls pass are filed under. Absent, the content stands in for it.
   */
  widgetId?: string;
  /** What the host does with the widget's prompt calls. */
  prompts?: WidgetPrompts;
  /**
   * The `<base>` the block decided (`useWidgetBase`), the same one its preview
   * drew under; null for none, undefined while it is still undecided, and the
   * frame waits blank rather than loading once without workspace files and
   * again with them.
   */
  base: string | null | undefined;
  /**
   * The height of the preview this widget replaces. The box holds it, and the
   * widget stays transparent over the preview, until its document reports.
   */
  handoffHeight?: number;
  /** The widget's document reported its first height: it is now on screen. */
  onShown?: () => void;
  /** A line drawn under the widget, handed what opens its expanded view: a
   *  bot's chat names the widget there. It stays in view while the widget in
   *  the chat is hidden behind that view. */
  caption?: (expand: () => void) => ReactNode;
}

/** The expanded view, from its open to the end of its close. */
interface ExpandedView {
  /** Settled as it opens: its own frame lent to it where the browser can move
   *  one without reloading it (`live`), a fresh copy where it cannot, and the
   *  widget's size in the chat, held from then on so the chat keeps the room
   *  while the frame is away. One object for the view's life. */
  opened: { live: boolean; width: number; height: number };
  /** The fresh copy's own height report. */
  freshHeight: number | null;
  /** The view is on screen: the widget in the chat hides. */
  covered: boolean;
  /** Asked to close: the view plays its close, then reports it done. */
  closing: boolean;
}

/**
 * Last reported height per widget content, so a revisited thread reserves the
 * real height immediately instead of the 150px guess — the first live report
 * then lands as a small correction rather than a layout jolt. Session-scoped.
 */
const lastKnownHeights = new Map<string, number>();

/** The box's height before any is known, and its width before it is measured. */
const COLD_HEIGHT = 150;
const COLD_WIDTH = 560;

/** The cache outlives unmounts by design; wiped on sign-out/account switch
 * (module singletons outlive React — web/AGENTS.md). Exported for tests. */
export function resetInlineWidgetHeightCache() {
  lastKnownHeights.clear();
}
registerAuthReset(resetInlineWidgetHeightCache);

function widgetHeightKey(html: string, data?: Record<string, string>): string {
  const h = djb2(html);
  let dataSig = '';
  if (data) {
    for (const k of Object.keys(data)) dataSig += `${k}:${data[k].length};`;
  }
  return `${h}|${html.length}|${dataSig}`;
}

/** Whether the browser can move a frame without reloading its document. */
const canMoveFrame = () => typeof Element !== 'undefined' && 'moveBefore' in Element.prototype;

/** DOM's lib types `moveBefore` on Document only. */
type MovingParent = Element & { moveBefore(node: Node, child: Node | null): void };

/** Moves `host` to the end of `parent`, its frame keeping its document. */
function moveFrame(parent: Element, host: Element): void {
  if (host.parentNode !== parent) (parent as MovingParent).moveBefore(host, null);
}

export default function InlineWidget({
  html, title, prompts, data, widgetId, base, handoffHeight, onShown, caption,
}: InlineWidgetProps) {
  const iframeRef = useRef<HTMLIFrameElement>(null);
  const [zoom, setZoom] = useState<{ src: string; alt?: string } | null>(null);
  // The expanded view while it is open or closing, which every way in and
  // out sets as one.
  const [view, setView] = useState<ExpandedView | null>(null);
  const fullscreen = view !== null;
  // The element that carries the frame and what is drawn over it. The frame
  // is rendered into it once and never re-created. The widget owns it and
  // every move of it: it sits in the widget's place in the chat, and the
  // expanded view's stage borrows it, frame and document with it.
  const [host] = useState(() => {
    const el = document.createElement('div');
    el.className = 'inline-widget-host';
    return el;
  });
  const slotRef = useRef<HTMLDivElement | null>(null);
  const placeHome = useCallback((slot: HTMLDivElement | null) => {
    slotRef.current = slot;
    if (slot && !host.isConnected) slot.append(host);
  }, [host]);
  // Lends the frame to the expanded view while it is open, and takes it back
  // as the view goes, before its elements leave the page (a frame taken out of
  // the page loses its document).
  const lendFrame = useCallback((stage: HTMLDivElement | null) => {
    if (!stage) return undefined;
    const home = host.parentElement;
    moveFrame(stage, host);
    return () => {
      if (home?.isConnected) moveFrame(home, host);
    };
  }, [host]);

  const heightKey = useMemo(() => widgetHeightKey(html, data), [html, data]);
  const storageId = widgetId ?? `content:${heightKey}`;
  // Seeded with what is kept when the document is built, and not rebuilt for
  // a write: that would reload the widget it came from. Once loaded, a frame
  // is handed the writes of the widget's other frame (useHtmlSandbox), so the
  // inline frame sees what was changed in a fresh expanded copy and the other
  // way round.
  const srcDoc = useMemo(
    () => (base === undefined
      ? undefined
      : buildHtmlSrcDoc({ html, data, base: base ?? undefined, storageSeed: readWidgetStorage(storageId) })),
    [html, data, base, storageId],
  );
  // A call from the dialog closes it first, so the turn, the box or the new
  // thread it leads to is in view.
  const inlinePrompts = useMemo(() => framePrompts(prompts, { widgetId: storageId, title }), [prompts, storageId, title]);
  const dialogPrompts = useMemo(
    () => framePrompts(prompts, { widgetId: storageId, title }, () => setView((v) => v && { ...v, closing: true })),
    [prompts, storageId, title],
  );
  const onZoom = (src: string, alt?: string) => setZoom({ src, alt });

  // Expanded, the same frame answers as the dialog's: its prompt calls close
  // the dialog first, and it offers no lightbox, which portaled beside a modal
  // dialog would sit outside its focus trap and close it on a click.
  const { height, onFrameLoad, retryAt } = useHtmlSandbox({
    iframeRef,
    autoHeight: true,
    prompts: fullscreen ? dialogPrompts : inlinePrompts,
    storageId,
    onZoom: fullscreen ? undefined : onZoom,
  });

  // The width the widget has in the chat: the expanded view lays it out at the
  // same width, so it opens drawn as the person just saw it. 0 until measured.
  const inlineWidth = useContainerWidth(slotRef, 1);

  const lastRecorded = useRef<number | null>(null);
  useEffect(() => {
    // Record only fresh measurements — a key change alone must not re-file the
    // previous document's height under the new content's key — and only the
    // chat's: expanded, the frame may lay out at another width.
    if (fullscreen) return;
    if (height != null && height !== lastRecorded.current) {
      lastKnownHeights.set(heightKey, height);
      lastRecorded.current = height;
    }
  }, [height, heightKey, fullscreen]);

  const shown = useEffectEvent(() => onShown?.());
  useEffect(() => {
    if (height != null) shown();
  }, [height]);

  // Live report wins; the preview's height or a cached one bridges the load;
  // 150px is the cold guess.
  const displayHeight = height ?? handoffHeight ?? lastKnownHeights.get(heightKey) ?? null;
  // Over a preview, nothing shows until the widget has drawn: the preview
  // under it stays the picture until then.
  const visible = handoffHeight != null ? height != null : displayHeight != null;

  const expand = () => setView((v) => v ?? {
    opened: { live: canMoveFrame(), width: inlineWidth || COLD_WIDTH, height: displayHeight ?? COLD_HEIGHT },
    freshHeight: null,
    covered: false,
    closing: false,
  });
  const opened = view?.opened;
  const viewport = useViewportSize(fullscreen);
  // The frame in the view: its height there, or its height in the chat until
  // it reports one there.
  const reported = opened?.live ? height : view?.freshHeight ?? null;
  const expanded = opened && {
    live: opened.live,
    layout: fullscreenLayout(opened, viewport),
    contentHeight: reported ?? opened.height,
    ready: reported != null,
  };
  const expandedStyle = expanded && expandedFrameStyle(expanded.layout, expanded.contentHeight);
  // Built when opened, from what the widget has kept by then.
  const freshSrcDoc = useMemo(
    () => (opened && !opened.live && base !== undefined
      ? buildHtmlSrcDoc({ html, data, base: base ?? undefined, storageSeed: readWidgetStorage(storageId) })
      : undefined),
    [opened, html, data, base, storageId],
  );

  // One action set for both surfaces, built on the inline document. A copy
  // that leaves the app carries no grant: what the markup names under the base
  // is inlined, and the base dropped.
  const exportDoc = () => {
    const build = (markup: string) => buildHtmlSrcDoc({ html: markup, data, storageSeed: readWidgetStorage(storageId) });
    if (!base) return build(html);
    const inlined = inlineWorkspaceImages(html, base);
    return typeof inlined === 'string' ? build(inlined) : inlined.then(build);
  };
  // Its actions are offered only once `srcDoc` is built, so the '' is never acted on.
  const actions = useHtmlActions({ mode: 'widget', srcDoc: srcDoc ?? '', exportDoc, fileName: title });

  // No max-height cap — widgets span naturally to fit content (charts, tables,
  // dashboards). The agent controls HTML output and the skill doc guides it to
  // keep widgets reasonable. A cap would add scroll-in-scroll UX that's worse
  // than a tall widget pushing chat down.
  return (
    <>
      <div className="inline-widget-container" style={view?.covered ? { visibility: 'hidden' } : undefined}>
        <div ref={placeHome} className="inline-widget-slot" style={opened?.live ? { height: opened.height } : undefined} />
        {/* Popup tokens: links the agent embeds must open as REAL tabs — a
            sandbox-inheriting tab has no cookie access, so external sites' bot
            checks break. buildHtmlSrcDoc's click handler forces noopener, and a
            noopener'd tab is the reach a chat markdown link already has. The
            hint is drawn over the frame wherever the frame is. */}
        {createPortal(
          <>
            <iframe
              ref={iframeRef}
              srcDoc={srcDoc}
              {...WIDGET_FRAME}
              title={title || 'Widget'}
              className="inline-widget-frame"
              onLoad={onFrameLoad}
              style={expanded?.live && expandedStyle
                ? expandedStyle
                : { height: `${displayHeight ?? COLD_HEIGHT}px`, opacity: visible ? 1 : 0 }}
            />
            <FrameActionHint retryAt={retryAt} />
          </>,
          host,
        )}
        {height == null && handoffHeight == null && (
          // Shown until the document reports its first measurement — even when a
          // cached height already reserved the box, the content is still loading.
          <span className="inline-widget-loading">
            <Loader
              size={14}
              label="Rendering widget"
              className="text-(--color-text-tertiary)"
            />
          </span>
        )}
        {/* Kept while expanded, hidden with the widget: the dialog hands focus
            back to the control that opened it after a key (dialog.tsx). */}
        {srcDoc !== undefined && (
          <HtmlActionBar
            variant="overlay"
            onFullscreen={expand}
            onOpenInNewTab={actions.openInNewTab}
            onDownload={actions.downloadHtml}
            onExportPdf={actions.exportPdf}
          />
        )}
        {expanded && expandedStyle && srcDoc !== undefined && (
          <HtmlFullscreenModal
            title={title || 'Widget'}
            actions={actions}
            layout={expanded.layout}
            origin={slotRef}
            contentHeight={expanded.contentHeight}
            ready={expanded.ready}
            closing={view?.closing ?? false}
            onClose={() => setView((v) => v && { ...v, closing: true })}
            onClosed={() => setView(null)}
            onShown={() => setView((v) => v && { ...v, covered: true })}
          >
            {expanded.live ? (
              <div ref={lendFrame} className="html-fullscreen-live" />
            ) : freshSrcDoc !== undefined && (
              <FreshFrame
                title={title || 'Widget'}
                srcDoc={freshSrcDoc}
                style={expandedStyle}
                prompts={dialogPrompts}
                storageId={storageId}
                onHeight={(freshHeight) => setView((v) => v && { ...v, freshHeight })}
              />
            )}
          </HtmlFullscreenModal>
        )}
        {zoom && <ImageLightbox src={zoom.src} alt={zoom.alt} open onClose={() => setZoom(null)} />}
      </div>
      {caption?.(expand)}
    </>
  );
}

interface FreshFrameProps {
  title: string;
  srcDoc: string;
  style: CSSProperties;
  prompts: FramePrompts;
  storageId: string;
  onHeight: (height: number) => void;
}

/**
 * Where a frame cannot be moved, the expanded view shows a document of its
 * own, laid out and enlarged as the widget's own frame would be.
 */
function FreshFrame({ title, srcDoc, style, prompts, storageId, onHeight }: FreshFrameProps) {
  const iframeRef = useRef<HTMLIFrameElement>(null);
  // No zoom here: the dialog is already the enlarged view, and a lightbox
  // portaled beside a modal dialog would sit outside its focus trap and
  // pointer lock, so its clicks would close the dialog under it.
  const { height, pushTheme, onFrameLoad, retryAt } = useHtmlSandbox({
    iframeRef, autoHeight: true, prompts, storageId,
  });
  const report = useEffectEvent(onHeight);
  useEffect(() => {
    if (height != null) report(height);
  }, [height]);

  return (
    <div>
      <iframe
        ref={iframeRef}
        srcDoc={srcDoc}
        {...WIDGET_FRAME}
        className="html-fullscreen-frame"
        style={style}
        title={title}
        // A srcDoc bakes the theme in at build time: the live one is pushed
        // once it loads, as a frame made before a theme change would miss it.
        onLoad={() => {
          pushTheme();
          onFrameLoad();
        }}
      />
      <FrameActionHint retryAt={retryAt} />
    </div>
  );
}
