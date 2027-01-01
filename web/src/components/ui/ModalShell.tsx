import React, { useEffect, useId, useLayoutEffect, useRef } from 'react';
import { useTranslation } from 'react-i18next';
import { animate, motion, useMotionValue, useReducedMotion } from '@/lib/framer';
import { X } from 'lucide-react';
import { useBackdropDismiss, useDialogA11y } from '@/hooks/useDialogA11y';
import { heldTop } from '@/hooks/useHeldTop';
import { useIsMobile } from '@/hooks/useIsMobile';
import { useSwipeToDismiss } from '@/hooks/useSwipeToDismiss';
import { DURATION, TWEEN } from '@/lib/motion';
import { cn } from '@/lib/utils';
import { FooterMessage, type MessageTone } from './footer-message';

/**
 * The one shell for a form dialog: a centred panel that enters and leaves
 * with motion, whose height follows its content smoothly rather than jumping
 * when a section folds open or a result lands. It opens centred and then keeps
 * its top edge (`heldTop`), so only the bottom moves. Header is pinned, the body
 * scrolls, the footer is pinned. On a phone it is a bottom sheet that can be
 * swiped away. Exit animations need an `AnimatePresence` around the call
 * site's conditional render.
 *
 * Height is animated as a real height, not a transform, so text never
 * squashes mid-motion. The panel measures its content and follows it; until
 * the first measurement it is `auto`, which is also what a test renderer
 * with no layout sees.
 *
 * A shell opened over another shows one panel at a time: the one underneath
 * is `covered` and steps out of view, the one on top is `stacked` and leaves
 * the dimming to it, so the page behind is dimmed once rather than twice.
 */

const WIDTH = {
  narrow: 'max-w-md',
  standard: 'max-w-lg',
  wide: 'max-w-2xl',
  /** A table of a few columns beside each row's status and actions. */
  table: 'max-w-3xl',
} as const;

/**
 * Where a `top` panel is held: where one of `height` would be centred, and a
 * tenth down at least. Of no fixed height, it is held for a tall one, so a
 * small one sits a little above the middle with room to grow.
 */
const topEdge = (height = 640) => ({
  paddingTop: `max(10vh, 50vh - ${height / 2}px)`,
  maxHeight: `min(85vh, 50vh + ${height / 2 - 16}px)`,
});

/** Where the panel sits, and how it comes in from there. */
const RISE = { initial: { opacity: 0, y: 12, scale: 0.98 }, animate: { opacity: 1, y: 0, scale: 1 }, exit: { opacity: 0, y: 6, scale: 0.98 } };
const PLACEMENT = {
  center: { backdrop: 'items-start justify-center px-4', corners: 'rounded-lg', maxHeight: 'calc(100dvh - 3rem)', motion: RISE },
  /** Its top edge and the room under it are `topEdge`'s. */
  top: { backdrop: 'items-start justify-center p-4', corners: 'rounded-lg', maxHeight: undefined, motion: RISE },
  /** A phone's, whichever is asked for. */
  sheet: {
    backdrop: 'items-end justify-center',
    corners: 'rounded-t-3xl',
    maxHeight: '90dvh',
    motion: { initial: { opacity: 0, y: 32 }, animate: { opacity: 1, y: 0 }, exit: { opacity: 0, y: 24 } },
  },
  side: {
    backdrop: 'items-stretch justify-end',
    corners: 'rounded-none',
    maxHeight: undefined,
    motion: { initial: { opacity: 0, x: 32 }, animate: { opacity: 1, x: 0 }, exit: { opacity: 0, x: 24 } },
  },
};


/**
 * Padding is the shell's decision, not the caller's. A caller handing in its
 * own classes could silently delete the footer's safe-area inset, because
 * tailwind-merge resolves a later `py-*` over the `pb-[max(...)]` that keeps a
 * bottom sheet clear of the home indicator, and every detail overlay lost it
 * that way. Header, body and footer all read their horizontal padding here, so
 * the three edges cannot drift apart either.
 */
const DENSITY = {
  /** Forms and wizards: compact rows, buttons close to the fields. */
  form: {
    x: 'px-5',
    body: 'pb-5 gap-4',
    footer: 'pt-3 pb-[max(0.75rem,env(safe-area-inset-bottom))]',
  },
  /** Detail overlays: longer sections, read at a roomier rhythm. */
  reading: {
    x: 'px-6',
    body: 'pt-5 pb-5 gap-5',
    footer: 'pt-4 pb-[max(1rem,env(safe-area-inset-bottom))]',
  },
  /** One document, edge to edge: the viewer drawn as the body has its own
   *  padding and scroll. At the side the panel widens to a page's width. */
  page: {
    x: 'px-6',
    body: 'px-0',
    footer: 'pt-4 pb-[max(1rem,env(safe-area-inset-bottom))]',
  },
} as const;

const NOOP = () => {};

/**
 * Page scroll is held while any shell is mounted, and a nested pair releases
 * once. The capture is module-level and happens on the outermost lock only: a
 * nested shell reading the body for itself would read 'hidden', and restore
 * that if the outer shell unmounted first.
 */
let lockCount = 0;
let lockedOverflow = '';
function useScrollLock() {
  useEffect(() => {
    if (typeof document === 'undefined') return;
    if (lockCount === 0) lockedOverflow = document.body.style.overflow;
    lockCount += 1;
    document.body.style.overflow = 'hidden';
    return () => {
      lockCount -= 1;
      if (lockCount === 0) document.body.style.overflow = lockedOverflow;
    };
  }, []);
}

export function ModalShell({
  labelId,
  title,
  subtitle,
  header,
  onClose,
  dismissable = true,
  closeDisabled = false,
  width = 'standard',
  zIndex,
  density = 'form',
  covered = false,
  stacked = false,
  anchor = 'center',
  fixedHeight,
  footer,
  footerStart,
  message,
  messageTone,
  messageId,
  children,
}: {
  labelId: string;
  title?: React.ReactNode;
  subtitle?: React.ReactNode;
  /**
   * A whole header of the caller's own (an identity tile with its controls)
   * in place of the title block. It must render the element `labelId` names.
   */
  header?: React.ReactNode;
  onClose: () => void;
  /** False while the dialog owns work the user cannot get back by reopening. */
  dismissable?: boolean;
  /** The close control is shown but inert, for a save in flight. */
  closeDisabled?: boolean;
  width?: keyof typeof WIDTH;
  /** Defaults to the shell layer, one step higher when `stacked`, so a shell
   *  opened over another sits on top of it without saying so. */
  zIndex?: number;
  /** How roomy the panel sits: a form, a detail overlay's reading rhythm, or a document. */
  density?: keyof typeof DENSITY;
  /**
   * Another shell is open over this one. The panel fades out and goes inert
   * but stays mounted, so its state and scroll position are there when it
   * comes back; its backdrop stays, as the only dimming on the page.
   */
  covered?: boolean;
  /**
   * Opened over a shell that is `covered`. The backdrop still takes the click
   * outside, but paints nothing, since the shell underneath already dims.
   */
  stacked?: boolean;
  /**
   * Where the panel sits on a desktop screen. `center` opens in the middle,
   * `top` where a tall one would (`topEdge`), for one that opens small and fills. `side`
   * is a full-height panel on the right edge, for one item of a list or for a
   * form with no limit to its length (DESIGN.md § Dialogs): 26rem, 32 when
   * `width` is `wide`, or a page's 56 at `density` `page`. A phone gets the bottom sheet whichever is asked.
   */
  anchor?: 'center' | 'top' | 'side';
  /**
   * Hold the panel at this many pixels, the viewport permitting, whatever the
   * body holds. For a form whose body changes shape at the user's pick: the
   * panel and the controls above the change stay put, and a longer body
   * scrolls rather than growing the panel. A prop rather than the caller
   * sizing its own children, since the body's padding and scroll are the
   * shell's: a caller's fixed box would scroll inside that padding, a second
   * scroller in the first.
   */
  fixedHeight?: number;
  /** Pinned under the scroll body; lay the buttons out yourself. */
  footer?: React.ReactNode;
  /** A control at the footer's other end (Back, a test), which stays there as
   *  a message lands between it and the buttons. */
  footerStart?: React.ReactNode;
  /** What stopped the last press, said beside the buttons rather than in the
   *  body, where it would push the form and could land out of sight. */
  message?: React.ReactNode;
  /** `status` where the message is what the press waits for, not a refusal. */
  messageTone?: MessageTone;
  /** Names the message, for a field it is about to be described by it. */
  messageId?: string;
  children: React.ReactNode;
}) {
  const { t } = useTranslation();
  const close = dismissable && !closeDisabled ? onClose : NOOP;
  const dialogRef = useDialogA11y<HTMLDivElement>(close);
  const backdrop = useBackdropDismiss<HTMLDivElement>(close);
  const reducedMotion = useReducedMotion();
  const isMobile = useIsMobile();
  const place = PLACEMENT[isMobile ? 'sheet' : anchor];
  const side = place === PLACEMENT.side;
  const centred = place === PLACEMENT.center;
  const held = place === PLACEMENT.top ? topEdge(fixedHeight) : undefined;
  const space = DENSITY[density];
  const layer = zIndex ?? (stacked ? 1020 : 1010);
  // The subtitle says what the dialog is for, a warning at times, so it is
  // read as the dialog's description when it opens.
  const subtitleId = useId();
  const describedBy = !header && subtitle ? subtitleId : undefined;
  useScrollLock();

  // The panel follows the measured height of its content, except at the side,
  // where it is the screen's.
  const height = useMotionValue<number | 'auto'>('auto');
  const measuredRef = useRef<HTMLDivElement>(null);
  // A centred one is centred by its margins until it is measured, and held by
  // its top edge from there (`heldTop`).
  const top = useMotionValue<number | 'auto'>('auto');
  const heldRef = useRef<number | null>(null);
  const settledRef = useRef(false);
  // While the panel grows or shrinks to its content, the footer keeps to the
  // panel's bottom edge. Written straight to its style: a motion value lands a
  // frame late, and for that frame the buttons would hop.
  const footerRef = useRef<HTMLDivElement>(null);
  // Out of sight, and for the moment it takes to come back, it has no height to follow in view.
  const unseenRef = useRef(covered);
  useEffect(() => {
    if (covered) {
      unseenRef.current = true;
      return;
    }
    const seen = setTimeout(() => { unseenRef.current = false; }, DURATION.quick * 1000);
    return () => clearTimeout(seen);
  }, [covered]);
  useLayoutEffect(() => {
    const el = measuredRef.current;
    if (side) {
      // A sheet widened into a side panel mid-move: nothing follows its height
      // there, so the footer drops the offset it was riding on.
      footerRef.current?.style.removeProperty('translate');
      settledRef.current = false;
      return;
    }
    if (!el || typeof ResizeObserver === 'undefined') return;
    const hold = (next: number) => heldTop(heldRef.current, next, window.innerHeight);
    const ride = () => {
      const panel = height.get();
      if (footerRef.current && typeof panel === 'number') footerRef.current.style.translate = `0 ${panel - el.offsetHeight}px`;
    };
    const unride = height.on('change', ride);
    const ro = new ResizeObserver(() => {
      const next = el.offsetHeight;
      if (!next) return;
      const nextTop = hold(next);
      heldRef.current = nextTop;
      if (!settledRef.current || unseenRef.current) {
        settledRef.current = true;
        height.jump(next);
        top.jump(nextTop);
        ride();
        return;
      }
      ride();
      const leg = reducedMotion ? { duration: 0 } : TWEEN.fold;
      if (height.get() !== next) animate(height, next, leg);
      if (top.get() !== nextTop) animate(top, nextTop, leg);
    });
    ro.observe(el);
    // The window's own size changed, so the middle did.
    const recentre = () => {
      heldRef.current = null;
      const next = el.offsetHeight;
      if (!next) return;
      heldRef.current = hold(next);
      top.jump(heldRef.current);
    };
    window.addEventListener('resize', recentre);
    return () => {
      ro.disconnect();
      unride();
      window.removeEventListener('resize', recentre);
    };
  }, [height, top, reducedMotion, side]);

  const { contentRef, handleRef, dragY } = useSwipeToDismiss({
    onDismiss: close,
    enabled: isMobile && dismissable && !closeDisabled,
  });
  const panelRef = useRef<HTMLDivElement | null>(null);
  useEffect(() => {
    if (!isMobile) return;
    return dragY.on('change', (v) => {
      if (panelRef.current) panelRef.current.style.translate = `0 ${v}px`;
    });
  }, [isMobile, dragY]);

  const setPanelRef = (node: HTMLDivElement | null) => {
    panelRef.current = node;
    (dialogRef as React.MutableRefObject<HTMLDivElement | null>).current = node;
  };

  const panelMotion = reducedMotion
    ? { initial: { opacity: 0 }, animate: { opacity: 1 }, exit: { opacity: 0 } }
    : place.motion;
  // Stepping back, not leaving: no travel, and as quick as an exit so the
  // panel coming in over it is the one the eye follows.
  const coveredMotion = {
    ...(reducedMotion || isMobile ? { opacity: 0 } : { opacity: 0, scale: 0.98 }),
    transition: { duration: DURATION.exit },
  };

  return (
    <motion.div
      className={cn('fixed inset-0 flex', place.backdrop)}
      style={{ backgroundColor: stacked ? 'transparent' : 'var(--color-bg-overlay-strong)', zIndex: layer, paddingTop: held?.paddingTop }}
      initial={{ opacity: 0 }}
      animate={{ opacity: 1 }}
      exit={{ opacity: 0, transition: { duration: DURATION.exit } }}
      transition={{ duration: DURATION.quick }}
      {...backdrop}
    >
      <motion.div
        ref={setPanelRef}
        role="dialog"
        data-slot="dialog"
        aria-modal="true"
        aria-labelledby={labelId}
        aria-describedby={describedBy}
        tabIndex={-1}
        inert={covered}
        // Clipped, not hidden: an overflow-hidden box can still be scrolled
        // by focus, which would slide the header out of a pinned panel.
        className={cn(
          'relative w-full flex flex-col overflow-clip',
          side
            ? cn(
                'transition-[max-width] duration-enter motion-reduce:transition-none',
                density === 'page' ? 'max-w-[56rem]' : width === 'wide' ? 'max-w-[32rem]' : 'max-w-[26rem]',
              )
            : WIDTH[width],
          place.corners,
        )}
        // The open card styles float it on the page's ground inside their
        // edge, Terminal without the shadow. Neither is a value framer
        // animates, so a var() is safe here.
        style={{
          backgroundColor: 'var(--color-shell-float, var(--color-bg-elevated))',
          border: 'solid var(--color-shell-edge, var(--color-border-muted))',
          borderWidth: side ? '0 0 0 1px' : 1,
          boxShadow: 'var(--cs-float-shadow, var(--shadow-card))',
          height: side ? '100%' : height,
          ...(centred ? { marginTop: top, marginBottom: 'auto' } : {}),
        }}
        {...panelMotion}
        animate={covered ? coveredMotion : panelMotion.animate}
        exit={{ ...panelMotion.exit, transition: { duration: DURATION.exit } }}
        transition={TWEEN.enter}
      >
        <div
          ref={measuredRef}
          className={cn('flex flex-col', side && 'h-full')}
          style={{
            maxHeight: held?.maxHeight ?? place.maxHeight,
            // A viewer fills the box it is given, so it is given the tallest.
            ...(density === 'page' && !side ? { height: place.maxHeight } : {}),
            // Not shrunk to the panel, whose height is read off this box:
            // as a flex item it would settle wherever the panel was.
            ...(fixedHeight ? { height: fixedHeight, flexShrink: 0 } : {}),
          }}
        >
          {isMobile && (
            <div
              ref={handleRef}
              className="flex justify-center pt-2.5 pb-0.5 shrink-0 cursor-grab active:cursor-grabbing"
              style={{ touchAction: 'none' }}
            >
              <div className="w-10 h-1 rounded-full" style={{ backgroundColor: 'var(--color-border-default)' }} />
            </div>
          )}
          {dismissable && (
            <button
              type="button"
              onClick={onClose}
              disabled={closeDisabled}
              className="absolute top-3 right-3 p-1.5 rounded transition-colors hover:bg-foreground/10 disabled:opacity-40 disabled:pointer-events-none"
              style={{ color: 'var(--color-text-tertiary)' }}
              aria-label={t('common.close')}
            >
              <X className="h-4 w-4" />
            </button>
          )}
          {header ? (
            <div data-slot="dialog-header" className={cn('rule-b shrink-0 pt-5 pb-4', space.x)}>
              {header}
            </div>
          ) : (
            // The close button's room is set after the density's padding,
            // which would otherwise win over it and run a long title under it.
            <div data-slot="dialog-header" className={cn('shrink-0 pt-5 pb-3', space.x, 'pr-12')}>
              <h3 id={labelId} data-slot="dialog-title" data-bracket="title" className="text-lg font-semibold" style={{ color: 'var(--color-text-primary)' }}>
                {title}
              </h3>
              {subtitle && (
                <p id={subtitleId} data-slot="dialog-desc" className="text-xs mt-1" style={{ color: 'var(--color-text-tertiary)' }}>
                  {subtitle}
                </p>
              )}
            </div>
          )}
          <div
            ref={contentRef}
            className={cn('min-h-0 flex-1 overflow-y-auto flex flex-col', space.x, space.body)}
            style={{ overscrollBehaviorY: 'contain' }}
          >
            {children}
          </div>
          {footer && (
            <div
              ref={footerRef}
              data-slot="dialog-footer"
              className={cn('rule-t shrink-0', space.x, space.footer)}
              // Its own ground, for the body it passes over while the panel grows.
              style={{ backgroundColor: 'var(--color-shell-float, var(--color-bg-elevated))' }}
            >
              {/* One tree with or without a message, so the button just pressed keeps focus as one lands. */}
              <div className="flex flex-wrap items-center gap-x-4 gap-y-2">
                {footerStart && <div className="shrink-0">{footerStart}</div>}
                {message ? (
                  <FooterMessage id={messageId} tone={messageTone} className={cn('order-first basis-full', typeof message === 'string' && 'sm:order-none')}>
                    {message}
                  </FooterMessage>
                ) : null}
                <div className="grow">{footer}</div>
              </div>
            </div>
          )}
        </div>
      </motion.div>
    </motion.div>
  );
}
