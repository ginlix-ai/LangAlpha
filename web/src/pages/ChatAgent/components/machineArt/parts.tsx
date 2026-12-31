/**
 * What every machine drawing is made of: a body lit from the upper left, its
 * contact shadow and its light. Tones are the --color-art-* ramp, never a
 * gradient; hairlines stay 0.6px at any scale (DESIGN.md § Illustrations).
 */
import { useId, type ReactNode } from 'react';

import type { MachineState } from './machine';

export type Tone = 'top' | 's3' | 's2' | 's1' | 's0';
export type Line = 'mid' | 'lo';

/** A rounded rectangle with its own top and bottom radii. */
export function rp(x: number, y: number, w: number, h: number, rt: number, rb = rt): string {
  return (
    `M${x + rt} ${y}H${x + w - rt}Q${x + w} ${y} ${x + w} ${y + rt}V${y + h - rb}` +
    `Q${x + w} ${y + h} ${x + w - rb} ${y + h}H${x + rb}Q${x} ${y + h} ${x} ${y + h - rb}V${y + rt}Q${x} ${y} ${x + rt} ${y}Z`
  );
}

/** useId's colons and guillemets are not valid in a `url(#…)` reference. */
export function useClipId(): string {
  return `ma${useId().replace(/[^\w-]/g, '')}`;
}

interface BodyProps {
  x: number;
  y: number;
  w: number;
  h: number;
  rt?: number;
  rb?: number;
  /** Width of the curved sides, lit on the left and shaded off on the right. */
  side?: number;
  /** Height of the lit top edge, and of the shade along the bottom. */
  bevel?: number;
  tone?: Tone;
  line?: Line;
  /** The outline, where it is not the rounded rectangle. */
  d?: string;
}

/** A body with rounded sides, the way light falls on curved aluminium. */
export function Body({ x, y, w, h, rt = 4, rb = rt, side = 0, bevel = 0, tone = 's3', line = 'mid', d = rp(x, y, w, h, rt, rb) }: BodyProps) {
  const id = useClipId();
  return (
    <>
      <path className={`ma-${tone}`} d={d} />
      {(side > 0 || bevel > 0) && (
        <>
          <clipPath id={id}>
            <path d={d} />
          </clipPath>
          <g clipPath={`url(#${id})`}>
            {bevel > 0 && (
              <>
                <rect x={x} y={y} width={w} height={bevel} className="ma-top" />
                <rect x={x} y={y + h - bevel * 1.2} width={w} height={bevel * 1.2} className="ma-s1" />
              </>
            )}
            {side > 0 && (
              <>
                <rect x={x} y={y} width={side * 0.12} height={h} className="ma-s2" />
                <rect x={x + side * 0.12} y={y} width={side * 0.5} height={h} className="ma-top" />
                <rect x={x + w - side} y={y} width={side} height={h} className="ma-s2" />
                <rect x={x + w - side * 0.5} y={y} width={side * 0.5} height={h} className="ma-s1" />
                <rect x={x + w - side * 0.16} y={y} width={side * 0.16} height={h} className="ma-s0" />
              </>
            )}
          </g>
        </>
      )}
      <path className={`ma-edge ma-edge-${line}`} d={d} />
    </>
  );
}

/** The shadow of a display on the stand under it, where the two meet. */
export function CastShadow({ x, y, w, h }: { x: number; y: number; w: number; h: number }) {
  return <rect x={x} y={y} width={w} height={h} className="ma-cast" />;
}

export function Halo({ cx, rx, ry }: { cx: number; rx: number; ry: number }) {
  return <ellipse className="ma-halo" cx={cx} cy={0} rx={rx} ry={ry} />;
}

/**
 * The machine's light: lit while it runs, the accent while it gets ready or
 * goes down, a ring when off. Getting ready, it flickers like a disk at work.
 */
export function Led({ x, y, state, r }: { x: number; y: number; state: MachineState; r: number }) {
  if (state === 'off') return <circle cx={x} cy={y} r={r * 0.85} className="ma-ln ma-ln-mid" />;
  const lit = state === 'on' ? 'ma-led-on' : state === 'prep' ? 'ma-led-prep ma-led-busy' : 'ma-led-prep';
  return <circle cx={x} cy={y} r={r} className={lit} />;
}

const PAD = 8;

/** The user's own machine, kept smaller than a hosted one's stage, on its floor. */
export function Figure({ box, label, children }: { box: [number, number, number, number]; label: string; children: ReactNode }) {
  const [x0, y0, x1, y1] = box;
  const w = x1 - x0 + 2 * PAD;
  const h = y1 - y0 + PAD;
  return (
    <svg
      className="machine-art is-own"
      viewBox={`${x0 - PAD} ${y0 - PAD} ${w} ${h}`}
      width={w}
      height={h}
      // Narrower than its frame allows, it is held to the floor rather than the middle.
      preserveAspectRatio="xMidYMax meet"
      role="img"
      aria-label={label}
    >
      {children}
    </svg>
  );
}
