// beui.dev/components/motion/loader — trimmed to the one variant the app uses.
// The curated pre-cleanup set lives in git history: blob 3feea2e434deede55dd8040572d7b957c83f767a
// (was loader.reference.tsx).

import { useLayoutEffect, useRef, type CSSProperties } from "react";
import { useTranslation } from "react-i18next";
import { useMotionSafe } from "@/lib/reducedMotion";
import { cn } from "@/lib/utils";

// Terminal-style frame set — the loader CLI AI agents cycle through.
const ASCII_FRAMES = ["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"];

export interface LoaderProps {
  /** Glyph font size in px. */
  size?: number;
  /** Seconds per animation cycle. */
  speed?: number;
  /** Accessible label announced to screen readers. */
  label?: string;
  className?: string;
  /** Inline color/etc. — beats the default `text-foreground` class, so status
   *  tables can hand the glyph their accent (or `inherit`) directly. */
  style?: CSSProperties;
}

// ---------------------------------------------------------------------------
// Shared frame clock. A busy run renders dozens of loaders at once (thread
// rows, subagent rows, task cards) — per-instance intervals put dozens of
// unsynchronized 80ms timers on the main thread exactly when SSE traffic
// peaks. All instances at one cadence share ONE interval (and stay
// phase-synced); the interval exists only while a loader is mounted.
// ---------------------------------------------------------------------------

interface Ticker {
  frame: number;
  listeners: Set<(frame: number) => void>;
  id: ReturnType<typeof setInterval>;
}

const tickers = new Map<number, Ticker>();

/** Calls `draw` with the clock's current frame, then with each new one. */
function subscribeFrame(stepMs: number, draw: (frame: number) => void): () => void {
  let t = tickers.get(stepMs);
  if (!t) {
    const created: Ticker = {
      frame: 0,
      listeners: new Set(),
      id: setInterval(() => {
        created.frame = (created.frame + 1) % ASCII_FRAMES.length;
        created.listeners.forEach((l) => l(created.frame));
      }, stepMs),
    };
    t = created;
    tickers.set(stepMs, created);
  }
  t.listeners.add(draw);
  draw(t.frame);
  return () => {
    t.listeners.delete(draw);
    if (t.listeners.size === 0) {
      clearInterval(t.id);
      // A later generation may already own this cadence slot (React runs all
      // destroys before creates in a commit) — only remove our own entry.
      if (tickers.get(stepMs) === t) tickers.delete(stepMs);
    }
  };
}

export function Loader({
  size = 32,
  speed = 0.8,
  label,
  className,
  style,
}: LoaderProps) {
  const { t } = useTranslation();
  const name = label ?? t("common.loading");
  // Reduced motion slows the cycle rather than stopping it — it's a glyph
  // swap, not on-screen movement.
  const motionSafe = useMotionSafe();
  const stepMs = ((motionSafe ? speed : speed * 2.5) / ASCII_FRAMES.length) * 1000;
  // The clock writes the glyph itself, never through React: a tick would be an
  // update every 80ms, and each one restarts the time-sliced render of any
  // Suspense boundary filling in. Content slower to render than one tick then
  // never shows while a loader spins, least of all the content it stands for.
  // The rendered text is constant, so no re-render writes over the frame.
  const glyph = useRef<HTMLSpanElement>(null);
  useLayoutEffect(() => {
    const draw = (frame: number) => {
      // The text node's value, as React would set it: replacing the node would
      // wake every observer of added and removed nodes on each tick.
      const text = glyph.current?.firstChild;
      if (text) text.nodeValue = ASCII_FRAMES[frame];
    };
    return subscribeFrame(stepMs, draw);
  }, [stepMs]);

  return (
    <span
      role="status"
      aria-label={name}
      className={cn(
        "inline-flex items-center justify-center text-foreground",
        className,
      )}
      style={style}
    >
      <span
        ref={glyph}
        className="font-mono leading-none tabular-nums"
        style={{ fontSize: size, lineHeight: 1 }}
      >
        {ASCII_FRAMES[0]}
      </span>
      <span className="sr-only">{name}</span>
    </span>
  );
}

export default Loader;
