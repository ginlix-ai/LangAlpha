import * as React from "react"
import * as DialogPrimitive from "@radix-ui/react-dialog"
import { X } from "lucide-react"
import { useTranslation } from "react-i18next"

import { cn } from "@/lib/utils"
import { closeAutoFocus, focusIsLost } from "@/lib/inputModality"
import { useHeldTop } from "@/hooks/useHeldTop"
import { useIsMobile } from "@/hooks/useIsMobile"
import { FooterMessage, type MessageTone } from "./footer-message"
import { ModalOverlay } from "./overlay-portal"
import "./dialog.css"

// A sheet whose gesture fails to load still opens and closes, it just does not
// swipe. index.html's preload listener reports a chunk a deploy removed.
const DialogSwipe = React.lazy(() =>
  import("./dialog-swipe").catch(() => ({ default: () => null }))
)

const Dialog = DialogPrimitive.Root

const DialogTrigger = DialogPrimitive.Trigger

const DialogPortal = DialogPrimitive.Portal

const DialogClose = DialogPrimitive.Close

function DialogOverlay({
  className,
  ...props
}: React.ComponentProps<typeof DialogPrimitive.Overlay>) {
  return (
    <DialogPrimitive.Overlay
      className={cn(
        "fixed inset-0 z-1030 bg-(--color-bg-overlay-strong) overlay-fade",
        className
      )}
      {...props} />
  )
}

// Mobile swipe variant: flex column container, no overflow (inner scroll child handles it)
const DIALOG_MOBILE_SHEET_CLASSES =
  "fixed inset-x-0 mx-auto bottom-0 z-1030 flex flex-col w-full max-w-lg border bg-background shadow-lg rounded-t-3xl max-h-[90dvh] sheet-in";

// Desktop / centered: single-element grid with native overflow scroll.
// Centred through `transform`, not translate-*: the pop-in keyframes carry the
// centring translate in `transform`, and a separate `translate` would stack on
// top of it for the length of the animation. Its one column grows to an item's
// longest line unless the item may be narrower (`*:min-w-0`), and a long file
// name would take everything in the dialog past its edge.
// `useHeldTop` moves `top` as its height changes, so it opens centred and then
// keeps its top edge: a section folding open moves only its bottom.
const DIALOG_CENTERED_CLASSES =
  "fixed left-[50%] top-[50%] z-1030 grid w-full max-w-lg gap-4 border bg-background p-6 shadow-lg [transform:translate(-50%,-50%)] rounded-lg max-h-[calc(100dvh-3rem)] overflow-y-auto pop-in-center *:min-w-0";

// Pinned near the top and centred by its margins, not a transform, so it can
// grow downward without its first row moving: the command palette.
const DIALOG_COMMAND_CLASSES =
  "fixed inset-x-0 mx-auto top-[min(14vh,7.5rem)] z-1030 flex flex-col w-[calc(100vw-1.5rem)] max-w-[620px] max-h-[min(36rem,calc(100dvh-8rem))] overflow-hidden border bg-background shadow-lg rounded-xl pop-in-top *:min-w-0";

// The drawer keeps the same DOM across breakpoints so resizing preserves the draft.
const DIALOG_DRAWER_CLASSES =
  "fixed inset-y-0 right-0 z-1030 flex h-dvh w-full flex-col overflow-hidden rounded-none bg-background shadow-lg md:max-w-[32.5rem] md:border-l drawer-in *:min-w-0";

// The whole window, dark in both themes, and its own backdrop: an image's lightbox.
const DIALOG_LIGHTBOX_CLASSES =
  "fixed inset-0 z-1030 flex items-center justify-center bg-black/90 outline-hidden scrim-in";

function DialogContent({
  className,
  children,
  variant = 'default',
  closeDisabled = false,
  onFocusCapture,
  onCloseAutoFocus,
  ref,
  overlayRef,
  ...props
}: React.ComponentProps<typeof DialogPrimitive.Content> & {
  /** 'drawer' = right side on desktop, full screen on mobile.
   *  'default' = bottom-sheet on mobile, centered on desktop. 'centered' = always centered.
   *  'command' = pinned near the top on every screen, with no close button: Escape closes it.
   *  'lightbox' = the whole window, bringing its own close button and backdrop click. */
  variant?: 'default' | 'centered' | 'command' | 'drawer' | 'lightbox';
  /** Disable the close button and swipe while the owner refuses dismissal.
   * A completed swipe would otherwise leave the still-open sheet offscreen. */
  closeDisabled?: boolean;
  /** The backdrop, for a dialog that animates it itself. */
  overlayRef?: React.Ref<HTMLDivElement>;
}) {
  const { t } = useTranslation();
  // The layout it opened in, kept until it closes: the sheet and the centred
  // panel hold their children in different elements, so a window narrowed or a
  // tablet turned while it was open mounted them afresh, and a half-typed form
  // was gone.
  const isMobile = useIsMobile();
  const [shown, setShown] = React.useState(false);
  const [asSheet, setAsSheet] = React.useState(isMobile);
  if (!shown && asSheet !== isMobile) setAsSheet(isMobile);
  const swipeEnabled = asSheet && variant === 'default';

  // Radix hands focus back to a Dialog.Trigger on close, and a dialog opened
  // from state has none, so a keyboard user would be dropped on <body>. What
  // held focus at open takes it back then, after Radix's own return has run
  // and only where it left focus nowhere, so a trigger or a handler that
  // places focus itself is left alone. What held it is read from the first
  // focus to enter the dialog, which a field's autoFocus moves in before
  // Radix's own open focus runs, and which says where focus came from.
  const returnFocusRef = React.useRef<HTMLElement | null>(null);
  const enteredRef = React.useRef(false);
  const handleFocusCapture = (event: React.FocusEvent<HTMLDivElement>) => {
    if (!enteredRef.current) {
      enteredRef.current = true;
      const from = event.relatedTarget;
      returnFocusRef.current = from instanceof HTMLElement && !event.currentTarget.contains(from) ? from : null;
    }
    onFocusCapture?.(event);
  };
  const handleCloseAutoFocus = (event: Event) => {
    // Prevents the event after a click, so this returns focus only after keys.
    closeAutoFocus(onCloseAutoFocus)(event);
    const held = returnFocusRef.current;
    returnFocusRef.current = null;
    enteredRef.current = false;
    if (!held || event.defaultPrevented) return;
    queueMicrotask(() => {
      if (focusIsLost() && held.isConnected) held.focus({ preventScroll: true });
    });
  };

  // The centred panel holds its top edge; every other variant is pinned by its CSS.
  const holdTop = useHeldTop(!swipeEnabled && (variant === 'default' || variant === 'centered'));
  const panelRef = React.useCallback((node: HTMLDivElement | null) => {
    const release = holdTop(node);
    setShown(!!node);
    if (typeof ref === 'function') ref(node);
    else if (ref) (ref as React.MutableRefObject<HTMLDivElement | null>).current = node;
    return () => {
      release?.();
      setShown(false);
      if (typeof ref === 'function') ref(null);
      else if (ref) (ref as React.MutableRefObject<HTMLDivElement | null>).current = null;
    };
  }, [holdTop, ref]);

  // Hidden close button ref — clicking it triggers Radix's onOpenChange(false)
  const closeRef = React.useRef<HTMLButtonElement>(null);
  const dismiss = React.useCallback(() => closeRef.current?.click(), []);

  // State-backed nodes so the swipe binding re-attaches on portal remount
  const [containerNode, setContainerNode] = React.useState<HTMLDivElement | null>(null);
  const [contentNode, setContentNode] = React.useState<HTMLDivElement | null>(null);
  const [handleNode, setHandleNode] = React.useState<HTMLDivElement | null>(null);

  // Merge forwarded ref + container state setter
  const containerRefCb = React.useCallback((node: HTMLDivElement | null) => {
    setContainerNode(node);
    setShown(!!node);
    if (typeof ref === 'function') ref(node);
    else if (ref) (ref as React.MutableRefObject<HTMLDivElement | null>).current = node;
  }, [ref]);

  // Mobile bottom-sheet with swipe: 2-layer structure
  // Outer: flex column container for positioning + translate transform
  // Inner: flex-1 min-h-0 scroll child for content + touch handling
  if (swipeEnabled) {
    return (
      <DialogPortal>
        <DialogOverlay ref={overlayRef} />
        <DialogPrimitive.Content
          data-slot="dialog"
          data-sheet=""
          aria-describedby={undefined}
          ref={containerRefCb}
          className={cn(DIALOG_MOBILE_SHEET_CLASSES, className)}
          onFocusCapture={handleFocusCapture}
          onCloseAutoFocus={handleCloseAutoFocus}
          {...props}
        >
          {/* Drag handle */}
          <div
            ref={setHandleNode}
            data-slot="sheet-handle"
            className="flex justify-center pt-3 pb-1 shrink-0 cursor-grab active:cursor-grabbing"
            style={{ touchAction: 'none' }}
          >
            {/* Drawn as MobileBottomSheet's bar is. */}
            <div
              className="w-10 h-1 rounded-[calc(var(--cs-radius-mark,9999px)/2)]"
              style={{ backgroundColor: 'var(--color-shell-edge, var(--color-border-default))' }}
            />
          </div>
          {/* Scrollable content — mirrors MobileBottomSheet inner div */}
          <div
            ref={setContentNode}
            data-dialog-body=""
            className="flex-1 min-h-0 overflow-y-auto overflow-x-hidden grid content-start gap-4 px-6 pb-[max(1.5rem,env(safe-area-inset-bottom))] *:min-w-0"
            style={{ overscrollBehaviorY: 'contain' }}
          >
            {children}
          </div>
          <ModalOverlay />
          {/* Hidden close button for swipe dismiss */}
          <DialogPrimitive.Close ref={closeRef} className="hidden" aria-hidden />
          {/* Content renders only while open, so this loads on first open. */}
          {!closeDisabled && (
            <React.Suspense fallback={null}>
              <DialogSwipe
                container={containerNode}
                content={contentNode}
                handle={handleNode}
                onDismiss={dismiss}
              />
            </React.Suspense>
          )}
        </DialogPrimitive.Content>
      </DialogPortal>
    );
  }

  // A drawer keeps its own header and actions outside the scroll area.
  return (
    <DialogPortal>
      {variant !== 'lightbox' && <DialogOverlay ref={overlayRef} />}
      <DialogPrimitive.Content
        data-slot={variant === 'lightbox' ? 'lightbox' : 'dialog'}
        data-dialog-body={variant === 'default' || variant === 'centered' ? '' : undefined}
        aria-describedby={undefined}
        ref={panelRef}
        className={cn(
          variant === 'drawer' ? DIALOG_DRAWER_CLASSES
            : variant === 'command' ? DIALOG_COMMAND_CLASSES
              : variant === 'lightbox' ? DIALOG_LIGHTBOX_CLASSES : DIALOG_CENTERED_CLASSES,
          className
        )}
        onFocusCapture={handleFocusCapture}
        onCloseAutoFocus={handleCloseAutoFocus}
        {...props}>
        {children}
        <ModalOverlay />
        {variant !== 'command' && variant !== 'lightbox' && <DialogPrimitive.Close disabled={closeDisabled}
          className={cn(
            "absolute right-4 top-4 z-2 rounded-sm opacity-70 transition-opacity hover:opacity-100 disabled:pointer-events-none data-[state=open]:bg-accent data-[state=open]:text-muted-foreground",
            variant === 'drawer' && "tap-target top-[calc(0.75rem+env(safe-area-inset-top))] md:top-[calc(1rem+env(safe-area-inset-top))] inline-flex size-8 items-center justify-center rounded-md hover:bg-(--color-bg-hover)"
          )}>
          <X className="h-4 w-4" />
          <span className="sr-only">{t('common.close')}</span>
        </DialogPrimitive.Close>}
      </DialogPrimitive.Content>
    </DialogPortal>
  );
}

const DialogHeader = ({
  className,
  ...props
}: React.HTMLAttributes<HTMLDivElement>) => (
  <div
    data-slot="dialog-header"
    className={cn("flex flex-col space-y-1.5 text-center sm:text-left", className)}
    {...props} />
)
DialogHeader.displayName = "DialogHeader"

/**
 * A dialog's buttons, in sight whatever the rest does: where the window is too
 * short for the dialog, the body scrolls under them (dialog.css). `message` is
 * what stopped the last press, said beside the buttons it is about, where it
 * pushes nothing down and is never below the fold; with `messageTone="status"`,
 * what the press waits for. `start` is a control at the other end, which stays
 * there as a message lands between them. On a phone the buttons stand in a
 * column, or side by side with `row`.
 */
const DialogFooter = ({
  className,
  message,
  messageTone,
  start,
  row = false,
  children,
  ...props
}: React.HTMLAttributes<HTMLDivElement> & {
  message?: React.ReactNode;
  messageTone?: MessageTone;
  start?: React.ReactNode;
  row?: boolean;
}) => {
  const sentence = typeof message === 'string';
  // The buttons keep their place in the tree as a message comes and goes, so
  // the one just pressed keeps focus.
  return (
    <div
      data-slot="dialog-buttons"
      className={cn(
        "flex gap-2 sm:flex-row sm:items-center sm:justify-end",
        row ? "flex-row flex-wrap items-center justify-end" : "flex-col-reverse",
        message && (sentence ? "sm:flex-nowrap" : "sm:flex-wrap sm:gap-y-3"),
        className,
      )}
      {...props}
    >
      {start && <div className="mr-auto">{start}</div>}
      {message ? (
        <FooterMessage
          tone={messageTone}
          className={cn(row ? "order-first basis-full" : "order-last", sentence ? "sm:order-none" : "sm:order-first")}
        >
          {message}
        </FooterMessage>
      ) : null}
      {children}
    </div>
  );
}
DialogFooter.displayName = "DialogFooter"

function DialogTitle({
  className,
  ...props
}: React.ComponentProps<typeof DialogPrimitive.Title>) {
  return (
    <DialogPrimitive.Title
      data-slot="dialog-title"
      data-bracket="title"
      className={cn("text-lg font-semibold leading-6 tracking-tight", className)}
      {...props} />
  )
}

function DialogDescription({
  className,
  ...props
}: React.ComponentProps<typeof DialogPrimitive.Description>) {
  return (
    <DialogPrimitive.Description
      data-slot="dialog-desc"
      className={cn("text-sm text-muted-foreground", className)}
      {...props} />
  )
}

export {
  Dialog,
  DialogPortal,
  DialogOverlay,
  DialogClose,
  DialogTrigger,
  DialogContent,
  DialogHeader,
  DialogFooter,
  DialogTitle,
  DialogDescription,
}
