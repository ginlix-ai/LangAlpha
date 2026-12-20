import { useEffect, useLayoutEffect, useRef, useState, type MouseEvent, type PointerEvent as ReactPointerEvent, type RefObject } from 'react';
import { createPortal } from 'react-dom';
import { Undo2 } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { BotCharacter } from '@/components/botCharacter/BotCharacter';
import { lookHash, type BotCharacterState, type CharacterLook } from '@/components/botCharacter/look';
import { OverlayPortal } from '@/components/ui/overlay-portal';
import { DURATION } from '@/lib/motion';
import { useMotionSafe } from '@/lib/reducedMotion';

interface Props {
  name: string;
  look: CharacterLook;
  size: number;
  state: BotCharacterState;
  playArea?: RefObject<HTMLDivElement | null>;
}

type Point = { x: number; y: number };
type Grab = Point & { id: number; center: Point };
type Flight = Point & { size: number; landing?: 'drop' | 'fall' };
type Placement = Point & { host: HTMLElement };

const FALL_PATS = 10;
const STREAK_GAP_MS = 900;

/** Accelerate into the first impact, then lose height on each rebound. */
function fallFrames(from: Flight, to: DOMRect): Keyframe[] {
  const dx = to.left + to.width / 2 - from.x;
  const dy = to.top + to.height / 2 - from.y;
  const scale = to.width / from.size;
  const bounce = Math.min(64, Math.max(18, dy * 0.12));
  const frame = (offset: number, y: number, angle: number, zoom: number, squash = 1, easing = 'linear') => ({
    offset, easing,
    transform: `translate(${dx * offset}px, ${y}px) rotate(${angle}deg) scale(${zoom / squash}, ${zoom * squash})`,
  });
  return [
    frame(0, 0, 0, 1, 1, 'ease-out'),
    frame(0.12, -8, -18, 1, 1, 'cubic-bezier(.33, 0, .67, .33)'),
    frame(0.62, dy, 353, scale),
    frame(0.66, dy + 6, 360, scale, 0.78, 'ease-out'),
    frame(0.79, dy - bounce, 371, scale, 1, 'ease-in'),
    frame(0.91, dy + 2, 357, scale, 0.92, 'ease-out'),
    frame(1, dy, 360, scale),
  ];
}

/** Travel centre to centre in viewport coordinates. Ease the lateral
 * movement and scale, leaving the last quarter for a soft landing. */
function landingFrames(from: Flight, to: DOMRect): Keyframe[] {
  const dx = to.left + to.width / 2 - from.x;
  const dy = to.top + to.height / 2 - from.y;
  const lift = Math.min(48, 10 + Math.hypot(dx, dy) * 0.1);
  const scale = to.width / from.size;
  const frames = Array.from({ length: 17 }, (_, i) => {
    const t = i / 16;
    const travel = t * t * (3 - 2 * t);
    const height = dy * travel - 4 * lift * t * (1 - t);
    const zoom = 1 + (scale - 1) * travel;
    return {
      offset: t * 0.75,
      transform: `translate(${dx * travel}px, ${height}px) scale(${zoom})`,
    };
  });
  return [
    ...frames,
    { offset: 0.83, transform: `translate(${dx}px, ${dy + to.height * 0.03}px) scale(${scale * 1.06}, ${scale * 0.92})` },
    { offset: 1, transform: `translate(${dx}px, ${dy}px) scale(${scale})` },
  ];
}

// A portal move replaces the button, so bind again after each placement.
function useBotGaze(destination: RefObject<HTMLButtonElement | null>, look: CharacterLook, follow: boolean, placement?: Placement) {
  const reach = look.kit === 'panda' || look.accessory === 'glasses' ? 1.5 : 6;
  useEffect(() => {
    const el = destination.current;
    const pane = el?.closest<HTMLElement>('[data-bot-gaze-scope]');
    if (!follow || !el || !pane) return;

    let frame = 0;
    const reset = () => {
      cancelAnimationFrame(frame);
      delete el.dataset.tracking;
      el.style.removeProperty('--gaze');
    };
    const track = ({ pointerType, buttons, clientX, clientY }: PointerEvent) => {
      if (pointerType === 'touch' || buttons) return;
      cancelAnimationFrame(frame);
      frame = requestAnimationFrame(() => {
        const rect = el.getBoundingClientRect();
        const dx = clientX - rect.left - rect.width / 2;
        const dy = clientY - rect.top - rect.height / 2;
        // Keep the direction at a distance, with a soft limit on eye travel.
        const scale = reach / Math.hypot(dx, dy, rect.width / 2);
        if (!el.hasAttribute('data-tracking')) el.dataset.tracking = '';
        el.style.setProperty('--gaze', `${dx * scale}px ${dy * scale}px`);
      });
    };
    pane.addEventListener('pointermove', track, true);
    pane.addEventListener('pointerleave', reset);
    window.addEventListener('blur', reset);
    return () => {
      reset();
      pane.removeEventListener('pointermove', track, true);
      pane.removeEventListener('pointerleave', reset);
      window.removeEventListener('blur', reset);
    };
  }, [destination, follow, reach, placement]);
}

/** The header and chat share one character. Animating the SVG keeps
 * the work loop and the bot's own blinking clock running underneath a pat. */
export function LiveBotCharacter({ name, look, size, state, playArea }: Props) {
  const { t } = useTranslation();
  const motion = useMotionSafe();
  const [sleeping, setSleeping] = useState(false);
  const [reaction, setReaction] = useState<'smile' | 'delight'>();
  const [drag, setDrag] = useState<Flight>();
  const destination = useRef<HTMLButtonElement>(null);
  const floating = useRef<HTMLSpanElement>(null);
  const [placement, setPlacement] = useState<Placement>();
  const grab = useRef<Grab | null>(null);
  const dragged = useRef(false);
  const focusAfterMove = useRef(false);
  const patAnimation = useRef<Animation | undefined>(undefined);
  const pats = useRef(0);
  const lastPat = useRef(0);
  const rest = useRef<ReturnType<typeof setTimeout> | undefined>(undefined);
  const idle = state === 'idle';
  const phase = (lookHash(name) % 97) / 10;
  const width = placement ? 64 : size;

  useEffect(() => () => clearTimeout(rest.current), []);
  useEffect(() => () => patAnimation.current?.cancel(), [motion]);
  if (!motion && drag?.landing) setDrag(undefined);
  const canSleep = idle && !reaction && !drag;
  if (!canSleep && sleeping) setSleeping(false);
  useEffect(() => {
    if (!canSleep || sleeping) return;
    const timer = setTimeout(() => setSleeping(true), 90_000);
    return () => clearTimeout(timer);
  }, [canSleep, sleeping]);

  const follow = motion && idle && !sleeping && !drag;
  useBotGaze(destination, look, follow, placement);

  // The destination button moves between two different DOM parents. Keep
  // the unclipped drag layer until the new button is measured and reached.
  useLayoutEffect(() => {
    if (!drag && focusAfterMove.current) {
      focusAfterMove.current = false;
      // A tab during the trip wins over restoring the removed button.
      if (document.activeElement === document.body) destination.current?.focus({ preventScroll: true });
    }
    if (!drag?.landing || !floating.current || !destination.current) return;
    floating.current.style.removeProperty('translate');
    const bounds = destination.current.getBoundingClientRect();
    const falling = drag.landing === 'fall';
    const flight = floating.current.animate(falling ? fallFrames(drag, bounds) : landingFrames(drag, bounds), {
      duration: falling ? 960 : (DURATION.reveal + DURATION.press) * 1000,
      fill: 'forwards',
    });
    flight.onfinish = () => setDrag(undefined);
    return () => flight.cancel();
  }, [drag, placement]);

  function pat(event: MouseEvent<HTMLButtonElement>) {
    if (drag || (dragged.current && event.detail !== 0)) return;
    const el = event.currentTarget;
    patAnimation.current?.cancel();
    const now = performance.now();
    if (now - lastPat.current > STREAK_GAP_MS) pats.current = 0;
    lastPat.current = now;
    const count = ++pats.current;
    const host = playArea?.current;
    const fall = count === FALL_PATS && host && host.clientWidth > 0 && host.clientHeight > 0;
    const delight = count % 3 === 0 || !!fall;
    setReaction(delight ? 'delight' : 'smile');
    clearTimeout(rest.current);
    rest.current = setTimeout(() => {
      pats.current = 0;
      setReaction(undefined);
    }, delight ? 2400 : 1300);
    if (fall) {
      focusAfterMove.current = event.detail === 0 && !placement;
      pats.current = 0;
      const rect = el.getBoundingClientRect();
      const x = rect.left + rect.width / 2;
      const y = rect.top + rect.height / 2;
      const area = host.getBoundingClientRect();
      setPlacement({ host, x: (x - area.left) / area.width, y: 1 });
      if (motion) setDrag({ x, y, size: width, landing: 'fall' });
    } else if (motion) {
      patAnimation.current = el.querySelector('svg')?.animate?.([
        { transform: 'scale(1.12, .83)' },
        { transform: delight ? 'translateY(-20%) rotate(-12deg)' : 'translateY(-10%)' },
        { transform: 'scale(1.06, .94)' },
        { transform: 'none' },
      ], DURATION.reveal * 1000);
    }
  }

  function dragAt(e: ReactPointerEvent<HTMLButtonElement>): Flight | undefined {
    const held = grab.current;
    if (held?.id !== e.pointerId) return;
    const dx = e.clientX - held.x;
    const dy = e.clientY - held.y;
    if (!dragged.current && Math.hypot(dx, dy) <= 6) return;
    return { x: held.center.x + dx, y: held.center.y + dy, size: width };
  }

  function move(e: ReactPointerEvent<HTMLButtonElement>) {
    const next = dragAt(e);
    if (!next) return;
    dragged.current = true;
    // Mount once. Only the pointer offset changes until release.
    if (drag && floating.current) {
      floating.current.style.translate = `${next.x - drag.x}px ${next.y - drag.y}px`;
    } else {
      setDrag(next);
    }
  }

  function release(e: ReactPointerEvent<HTMLButtonElement>) {
    if (grab.current?.id !== e.pointerId) return;
    const drop = dragAt(e);
    grab.current = null;
    if (!drop) return;
    dragged.current = true;
    pats.current = 0;
    setDrag(motion ? { ...drop, landing: 'drop' } : undefined);
    const target = playArea?.current;
    const rect = target?.getBoundingClientRect();
    if (!target || !rect?.width || !rect.height ||
        e.clientX < rect.left || e.clientX > rect.right || e.clientY < rect.top) {
      setPlacement(undefined);
      return;
    }
    // Anchor the centre to the available space. Drops on the composer
    // sit at its upper edge, even as it grows or the file panel opens.
    setPlacement({
      host: target,
      x: (drop.x - rect.left) / rect.width,
      y: e.clientY >= rect.bottom ? 1 : (drop.y - rect.top) / rect.height,
    });
  }

  function returnToHeader(event: MouseEvent<HTMLButtonElement>) {
    const rect = destination.current?.getBoundingClientRect();
    if (drag || !rect) return;
    focusAfterMove.current = event.detail === 0;
    pats.current = 0;
    if (motion) setDrag({ x: rect.left + width / 2, y: rect.top + width / 2, size: width, landing: 'drop' });
    setPlacement(undefined);
  }

  const pose = idle && sleeping && !reaction ? 'sleeping' : state;
  const recall = t('bots:chat.recall', { name });
  const offset = (fraction: number) => `clamp(4px, calc(${fraction * 100}% - ${width / 2}px), calc(100% - ${width + 4}px))`;
  const button = (
    <button
      key="character"
      ref={destination}
      type="button"
      className="bc-live tap-target inline-grid shrink-0 place-items-center select-none rounded-full"
      data-testid="bot-avatar"
      data-look="character"
      data-draggable={playArea ? '' : undefined}
      data-landing={drag?.landing}
      data-roaming={placement ? '' : undefined}
      data-perched={placement?.y === 1 ? '' : undefined}
      data-reaction={reaction}
      data-gear={look.accessory}
      data-kit={look.kit}
      aria-label={t('bots:chat.pat', { name })}
      style={{
        width, height: width, opacity: drag ? 0 : 1,
        touchAction: playArea ? 'none' : 'manipulation',
        left: placement && offset(placement.x),
        top: placement && offset(placement.y),
      }}
      onPointerEnter={() => setSleeping(false)}
      onFocus={() => setSleeping(false)}
      onPointerDown={(e) => {
        if (!playArea || e.button !== 0 || !e.isPrimary || grab.current || drag) return;
        dragged.current = false;
        e.currentTarget.setPointerCapture(e.pointerId);
        const rect = e.currentTarget.getBoundingClientRect();
        grab.current = {
          id: e.pointerId, x: e.clientX, y: e.clientY,
          center: { x: rect.left + rect.width / 2, y: rect.top + rect.height / 2 },
        };
      }}
      onPointerMove={move}
      onPointerUp={release}
      onLostPointerCapture={(e) => {
        if (grab.current?.id === e.pointerId) {
          grab.current = null;
          setDrag(undefined);
        }
      }}
      onClick={pat}
    >
      <BotCharacter look={look} size={width} state={pose} phase={phase} reaction={reaction} />
    </button>
  );
  return (
    <>
      {/* A reused button would send the release click straight to recall
          when reduced motion skips the flight. */}
      {placement ? (
        <button
          key="recall"
          type="button"
          className="tap-target grid shrink-0 place-items-center rounded-full border border-dashed border-(--color-border-muted) text-(--color-text-tertiary) hover:text-(--color-text-primary)"
          style={{ width: size, height: size }}
          aria-label={recall}
          title={recall}
          disabled={!!drag}
          onClick={returnToHeader}
        >
          <Undo2 size={16} />
        </button>
      ) : button}
      {placement && createPortal(button, placement.host)}
      {drag && (
        <OverlayPortal>
          <span
            ref={floating}
            data-bot-flight=""
            className="pointer-events-none fixed z-50"
            style={{ left: drag.x - drag.size / 2, top: drag.y - drag.size / 2 }}
          >
            <BotCharacter look={look} size={drag.size} state={pose} phase={phase} reaction={reaction} />
          </span>
        </OverlayPortal>
      )}
    </>
  );
}
