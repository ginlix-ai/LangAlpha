import { useEffect, useEffectEvent, useLayoutEffect, useRef, useState, type CSSProperties, type ReactNode, type RefObject } from 'react';
import { Dialog, DialogContent, DialogTitle } from '@/components/ui/dialog';
import HtmlActionBar from './HtmlActionBar';
import type { HtmlActions } from './useHtmlActions';
import { TOOLBAR_HEIGHT, fullscreenHeight, type FullscreenLayout } from './fullscreenSize';
import { playExpand, type ExpandRun } from './expandMotion';
import './HtmlFullscreenModal.css';

/** A frame that has not reported its height by now is shown as it is. */
const REPORT_WAIT_MS = 1500;

interface HtmlFullscreenModalProps {
  title: string;
  actions: HtmlActions;
  /** Width and magnification, from the widget's size in the chat (`fullscreenSize.ts`). */
  layout: FullscreenLayout;
  /** The widget's place in the chat: the open grows from it and the close lands on it. */
  origin: RefObject<HTMLElement | null>;
  /** The widget's height in the dialog, or in the chat until it reports one here. */
  contentHeight: number;
  /** The frame has reported its height: the open may play. */
  ready: boolean;
  /** Asked to close: the close plays, then `onClosed`. */
  closing: boolean;
  /** Esc, the close button or the backdrop asked to close. */
  onClose: () => void;
  onClosed: () => void;
  /** The dialog is on screen: the widget in the chat may hide. */
  onShown: () => void;
  /** The frame, which the dialog sizes and moves but never makes. */
  children: ReactNode;
}

/**
 * The widget enlarged, in a centered Radix dialog (portaled to body, so it
 * sidesteps the chat's layout) sized from the widget (`fullscreenSize.ts`). It
 * grows out of the widget's place in the chat and shrinks back into it
 * (`expandMotion.ts`). A file has no dialog of its own: the panel expands over
 * the chat instead.
 */
export default function HtmlFullscreenModal(props: HtmlFullscreenModalProps) {
  const { title, actions, layout, origin, contentHeight, ready, closing, onClose, onClosed, onShown, children } = props;
  const { height, scrolls } = fullscreenHeight(layout, contentHeight);
  const { pad } = layout;
  // The portal mounts the dialog a pass after this component, so what runs
  // once it is on the page keys on the element, held as state.
  const [content, setContent] = useState<HTMLDivElement | null>(null);
  const overlayRef = useRef<HTMLDivElement>(null);
  const surfaceRef = useRef<HTMLDivElement>(null);
  const toolbarRef = useRef<HTMLDivElement>(null);
  const padRef = useRef<HTMLDivElement>(null);
  const stageRef = useRef<HTMLDivElement>(null);
  const runRef = useRef<ExpandRun | null>(null);

  // A scrollbar that takes room (not an overlay one) comes out of the frame's
  // width, which would then scroll sideways too: the dialog widens by it,
  // measured before paint.
  const [gutter, setGutter] = useState(0);
  useLayoutEffect(() => {
    const padEl = padRef.current;
    setGutter(content && padEl && scrolls ? padEl.offsetWidth - padEl.clientWidth : 0);
  }, [content, scrolls, layout.width]);

  // A frame that has not drawn gets a moment to, so the dialog never grows out
  // of the chat empty; one that does not report in that time is shown anyway.
  const [waited, setWaited] = useState(false);
  const show = ready || waited;
  useEffect(() => {
    if (ready) return;
    const timer = setTimeout(() => setWaited(true), REPORT_WAIT_MS);
    return () => clearTimeout(timer);
  }, [ready]);

  // Plays once the frame first has something to show; read through an event so
  // the sizes it measures are the latest without replaying on each change.
  const begin = useEffectEvent((dialog: HTMLDivElement) => {
    const stage = stageRef.current;
    if (!stage) return undefined;
    onShown();
    // The close (×) is the dialog's own, drawn over the toolbar.
    const chrome = [surfaceRef.current, toolbarRef.current, dialog.querySelector<HTMLElement>(':scope > button')]
      .filter((el): el is HTMLElement => el != null);
    const run = playExpand({ content: dialog, stage, chrome, backdrop: overlayRef.current }, origin.current, !scrolls);
    runRef.current = run;
    return () => {
      run.cancel();
      runRef.current = null;
    };
  });
  useLayoutEffect(() => (content && show ? begin(content) : undefined), [content, show]);

  // Every way out (Esc, the close button, the backdrop, a prompt call from the
  // widget) plays the close first.
  const finish = useEffectEvent(onClosed);
  useLayoutEffect(() => {
    if (!closing) return;
    const run = runRef.current;
    if (run) run.close(origin.current, () => finish());
    else finish();
  }, [closing, origin]);

  return (
    <Dialog open onOpenChange={(open) => { if (!open) onClose(); }}>
      <DialogContent
        ref={setContent}
        overlayRef={overlayRef}
        variant="centered"
        className="html-fullscreen-modal max-w-none! max-h-none! p-0! overflow-hidden! bg-transparent! border-transparent! shadow-none! [animation:none]!"
        style={{ width: layout.width + gutter, height }}
        data-pending={show ? undefined : ''}
        aria-describedby={undefined}
      >
        <DialogTitle className="sr-only">{title}</DialogTitle>
        <div ref={surfaceRef} className="html-fullscreen-surface bg-background border shadow-lg rounded-lg" aria-hidden />
        <div className="html-fullscreen-body">
          <div ref={toolbarRef} className="html-fullscreen-toolbar" style={{ height: TOOLBAR_HEIGHT }}>
            <span className="html-fullscreen-title" title={title}>{title}</span>
            {/* No exit-fullscreen button here — the dialog's own close (×) is
                the canonical close, so a second one would overlap it. */}
            <HtmlActionBar
              onOpenInNewTab={actions.openInNewTab}
              onDownload={actions.downloadHtml}
              onExportPdf={actions.exportPdf}
            />
          </div>
          {/* Scrolls only a widget taller than the dialog can be, and can then be
              scrolled from the keyboard. */}
          <div
            ref={padRef}
            className="html-fullscreen-frame-pad"
            style={{ padding: `${pad.top}px ${pad.x}px ${pad.bottom}px`, '--frame-pad-bottom': `${pad.bottom}px` } as CSSProperties}
            data-scrolls={scrolls ? '' : undefined}
            tabIndex={scrolls ? 0 : undefined}
          >
            <div
              ref={stageRef}
              className="html-fullscreen-stage"
              style={{ width: Math.round(layout.layoutWidth * layout.zoom), height: Math.ceil(contentHeight * layout.zoom) }}
            >
              {children}
            </div>
          </div>
        </div>
      </DialogContent>
    </Dialog>
  );
}
