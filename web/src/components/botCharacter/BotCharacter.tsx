/**
 * A bot's character, drawn flat from its parts: a body in its hue, a face,
 * one accessory, and with the panda kit ears and eye patches. Pure: the look,
 * a size and a state give the drawing, and the state's motion is
 * `botCharacter.css`'s, keyed on the `bc-st-*` class (reduced motion stops
 * the loops in `styles/animations.css`; each state still reads from its pose
 * and eyes). At 24px and under it is compact: no shadow, no glint, no orb
 * or z, the body and what it wears still, framed close.
 */
import { useId, type CSSProperties, type ReactNode } from 'react';
import { cn } from '@/lib/utils';
import { CAP, EARS, SHAPES, type ShapeGeometry } from './geometry';
import type { BotAccessory, BotCharacterState, BotEyes, CharacterLook } from './look';
import { HUE_FILL, INK, type HueFill } from './palette';
import './botCharacter.css';

/** At or under this, the compact drawing. */
export const COMPACT_MAX = 24;

/** The full drawing keeps room above the body for a hat and below it for the
 * ground. */
const VIEW_FULL = '0 0 100 100';
/** The full drawing with nothing worn above the body: room for the ground. */
const VIEW_BARE = '5 6 90 90';

/** The compact drawing's frame: it draws no ground, so it holds the body
 *  and ears (every shape sits within 9..91) and what the bot wears, square
 *  and centred, as close as they allow, so a small avatar fills its box. */
function compactView(worn: Worn | null): string {
  const top = Math.min(9, worn?.top ?? 9);
  const bottom = Math.max(91, worn?.bottom ?? 91);
  const side = Math.max(bottom - top, 2 * Math.max(41, worn?.half ?? 0));
  const y = (top + bottom - side) / 2;
  return `${n(50 - side / 2)} ${n(y)} ${n(side)} ${n(side)}`;
}

/** Accessories drawn over the body rather than behind it. */
const FRONT: ReadonlySet<BotAccessory> = new Set(['headphones', 'glasses', 'bowtie', 'beanie', 'cap', 'santa']);

/** Two decimals, so a path stays short. */
const n = (x: number) => Math.round(x * 100) / 100;

const fill = (color: string, opacity?: number): CSSProperties =>
  opacity === undefined ? { fill: color } : { fill: color, fillOpacity: opacity };
const line = (color: string, width: number, opacity?: number): CSSProperties => ({
  fill: 'none',
  stroke: color,
  strokeWidth: width,
  strokeLinecap: 'round',
  ...(opacity === undefined ? {} : { strokeOpacity: opacity }),
});

function Eye({ kind, state, glint, color, panda }: {
  kind: BotEyes;
  state: BotCharacterState;
  glint: boolean;
  color: string;
  /** Light eyes on a dark patch, with a dark pupil for a glint. Each kind is
   *  drawn smaller there, so it sits inside the patch with the margin the
   *  dot keeps (about 2.2 units at the narrowest). */
  panda: boolean;
}) {
  if (state === 'done' || state === 'hello') return <path d="M-5.5 2Q0 -6 5.5 2" style={line(color, 3.2)} />;
  if (state === 'blocked') return <path d="M-5 0H5" style={line(color, 3.2)} />;
  if (state === 'sleeping') return <path d="M-5 -1Q0 4 5 -1" style={line(color, 3)} />;
  const shine = glint
    ? panda ? <circle cx="1" cy="1" r="2.2" style={fill(INK.eye)} /> : <circle cx="1.6" cy="-2" r="1.5" style={fill(INK.glint)} />
    : null;
  if (kind === 'strokes') {
    return panda
      ? <rect x="-2.2" y="-5.3" width="4.4" height="10.6" rx="2.2" style={fill(color)} />
      : <rect x="-2.7" y="-6.5" width="5.4" height="13" rx="2.7" style={fill(color)} />;
  }
  if (kind === 'ovals') return <>{panda ? <ellipse rx="4" ry="5.2" style={fill(color)} /> : <ellipse rx="5.6" ry="7" style={fill(color)} />}{shine}</>;
  if (kind === 'calm') {
    return panda
      ? <path d="M-4.8 -1A4.8 4.8 0 0 0 4.8 -1Z" style={fill(color)} />
      : <path d="M-5.4 -1A5.4 5.4 0 0 0 5.4 -1Z" style={fill(color)} />;
  }
  return <><circle r="4.6" style={fill(color)} />{shine}</>;
}

/** A four-pointed spark at (x, y), `k` its scale. */
function starPath(x: number, y: number, k: number): string {
  const p = (dx: number, dy: number) => `${n(x + dx * k)} ${n(y + dy * k)}`;
  return `M${p(0, -7)}C${p(1, -2)} ${p(2, -1)} ${p(7, 0)}C${p(2, 1)} ${p(1, 2)} ${p(0, 7)}C${p(-1, 2)} ${p(-2, 1)} ${p(-7, 0)}C${p(-2, -1)} ${p(-1, -2)} ${p(0, -7)}Z`;
}

/** A hat's crown over the body's top: its brim line, half width, path and peak. */
function dome(s: ShapeGeometry, shape: CharacterLook['shape'], pad: number) {
  const [y, w0] = CAP[shape];
  const w = w0 + pad;
  const k = (y - s.top + 4) / 0.75;
  return {
    y,
    w,
    d: `M${n(50 - w)} ${y + 1}C${n(50 - w)} ${n(y - k)} ${n(50 + w)} ${n(y - k)} ${n(50 + w)} ${y + 1}Z`,
    peak: n(y - 0.75 * k),
  };
}

/** What the bot wears, drawn, with how far its paint reaches (strokes
 *  included) in the drawing's units: its top and bottom, and its half width
 *  from the middle. Each reach is worked out beside its drawing from the same
 *  numbers, so the compact frame (`compactView`) holds it; the test measures
 *  the paint against it. */
interface Worn {
  node: ReactNode;
  top: number;
  bottom: number;
  half: number;
}

/** What the bot wears, glasses aside (drawn over the face, after it). */
function wear(accessory: Exclude<BotAccessory, 'none' | 'glasses'>, s: ShapeGeometry, shape: CharacterLook['shape'], c: HueFill): Worn {
  const t = s.top;
  switch (accessory) {
    case 'antenna': {
      const bulb = { x: 51, y: t - 15, r: 4.4 };
      return {
        top: bulb.y - bulb.r,
        bottom: t + 2.5,
        half: bulb.x + bulb.r - 50,
        node: (
          <g>
            <rect x="45" y={t - 2.5} width="10" height="5" rx="2.5" style={fill(INK.gear)} />
            <path d={`M50 ${t - 2}C50 ${t - 6} 51.5 ${t - 9} 51 ${t - 12}`} style={line(INK.gear, 2.2)} />
            <circle className="bc-bulb" cx={bulb.x} cy={bulb.y} r={bulb.r} style={fill(c.light)} />
          </g>
        ),
      };
    }
    case 'sprout':
      return {
        // The right leaf's tip is at t - 20, and its curve rises just past it.
        top: t - 20.2,
        // The stem's foot, at t + 1, and half its width.
        bottom: t + 2.2,
        // The left leaf's tip, at 38.
        half: 13,
        node: (
          <g className="bc-sway">
            <path d={`M50 ${t + 1}C50 ${t - 4} 49 ${t - 7} 50 ${t - 10}`} style={line(INK.leafStem, 2.4)} />
            <path d={`M49.6 ${t - 7}C46 ${t - 6} 40 ${t - 8} 38 ${t - 14}C43 ${t - 16} 48.5 ${t - 13} 49.6 ${t - 7}Z`} style={fill(INK.leaf)} />
            <path d={`M49.6 ${t - 7}C45 ${t - 9} 42 ${t - 11} 40 ${t - 13.4}`} style={line(INK.leafStem, 0.9)} />
            <path d={`M50.2 ${t - 9}C55 ${t - 8} 62 ${t - 12} 63 ${t - 20}C56 ${t - 21} 50.5 ${t - 16} 50.2 ${t - 9}Z`} style={fill(INK.leafLight)} />
            <path d={`M50.4 ${t - 9.5}C55 ${t - 12} 59 ${t - 15} 61.6 ${t - 19}`} style={line(INK.leafStem, 0.9)} />
          </g>
        ),
      };
    case 'santa': {
      const [y, w] = CAP[shape];
      const top = Math.max(3, t - 18);
      const tip = 50 + w + 7;
      const fold = 50 + w * 0.55;
      const pomY = top + 20;
      const trim = { fill: INK.snow, stroke: HUE_FILL.snow.shade, strokeWidth: 1.2 };
      return {
        top,
        bottom: Math.max(y + 5.6, pomY + 8.6),
        half: tip + 8.6 - 50,
        node: (
          <g>
            <path
              d={`M${50 - w} ${y} Q${50 - w * 0.62} ${top} 58 ${top} Q${tip} ${top} ${tip} ${pomY} L${fold} ${top + 12} L${50 + w} ${y}Z`}
              style={fill(INK.holly)}
            />
            <path d={`M${fold} ${top + 12} Q${tip - 3} ${top + 10} ${tip} ${pomY} L${50 + w} ${y}Z`} style={fill(INK.hollyShade)} />
            <rect x={48 - w} y={y - 5} width={2 * w + 4} height="10" rx="5" style={trim} />
            <circle className="bc-pom" cx={tip} cy={pomY} r="8" style={trim} />
          </g>
        ),
      };
    }
    case 'beanie': {
      const h = dome(s, shape, 1.5);
      const band = { x: n(50 - h.w - 1.5), y: h.y - 3.5, w: n(2 * h.w + 3), h: 8 };
      const bobble = { y: n(h.peak - 2.5), r: 4.8 };
      let ribs = '';
      for (let x = 50 - h.w + 3; x < 50 + h.w - 1; x += 4) ribs += `M${n(x)} ${h.y - 3}v7`;
      return {
        top: bobble.y - bobble.r,
        bottom: band.y + band.h,
        half: band.w / 2,
        node: (
          <g>
            <path d={h.d} style={fill(c.shade)} />
            <path d={h.d} style={fill(INK.ground, 0.18)} />
            <path
              d={`M${n(50 - h.w * 0.55)} ${h.y - 6}C${n(50 - h.w * 0.3)} ${n(h.peak + 3)} ${n(50 + h.w * 0.3)} ${n(h.peak + 3)} ${n(50 + h.w * 0.55)} ${h.y - 6}`}
              style={{ ...line(c.light, 1.4, 0.28), strokeLinecap: 'butt' }}
            />
            <rect x={band.x} y={band.y} width={band.w} height={band.h} rx="4" style={fill(c.light)} />
            <path d={ribs} style={{ ...line(c.shade, 1.2, 0.35), strokeLinecap: 'butt' }} />
            <circle cx="50" cy={bobble.y} r={bobble.r} style={fill(c.light)} />
          </g>
        ),
      };
    }
    case 'cap': {
      const h = dome(s, shape, 1);
      const button = { y: n(h.peak + 0.5), r: 2.2 };
      const brimTip = 50 + h.w + 15;
      return {
        top: button.y - button.r,
        // The brim's tip is at h.y + 3.5, and its underside dips just past it.
        bottom: h.y + 5,
        half: brimTip - 50,
        node: (
          <g>
            <path d={h.d} style={fill(INK.gear)} />
            <path d={`M50 ${n(h.peak + 0.5)}V${h.y - 1}`} style={{ ...line(INK.glint, 1.2, 0.14), strokeLinecap: 'butt' }} />
            <path
              d={`M${n(50 + h.w * 0.15)} ${h.y + 1}C${n(50 + h.w * 0.6)} ${h.y - 2} ${n(50 + h.w + 12)} ${h.y - 1} ${n(brimTip)} ${h.y + 3.5}C${n(50 + h.w + 8)} ${h.y + 6} ${n(50 + h.w * 0.5)} ${h.y + 5} ${n(50 + h.w * 0.15)} ${h.y + 1}Z`}
              style={fill(INK.gear)}
            />
            <circle cx="50" cy={button.y} r={button.r} style={fill(c.light)} />
          </g>
        ),
      };
    }
    case 'spark': {
      // A star at (x, y) of scale k reaches 7k from its middle.
      const big = { x: 79, y: t - 3, k: 1 };
      const small = { x: 88, y: t + 8, k: 0.5 };
      return {
        top: big.y - 7 * big.k,
        bottom: small.y + 7 * small.k,
        half: small.x + 7 * small.k - 50,
        node: (
          <>
            <g className="bc-tw" style={fill(c.light)}><path d={starPath(big.x, big.y, big.k)} /></g>
            <g className="bc-tw bc-tw2" style={fill(c.light)}><path d={starPath(small.x, small.y, small.k)} /></g>
          </>
        ),
      };
    }
    case 'bamboo': {
      const stalk = { top: t - 21, foot: t + 1, width: 5 };
      return {
        // Its round caps reach half its width past each end.
        top: stalk.top - stalk.width / 2,
        bottom: stalk.foot + stalk.width / 2,
        // The upper leaf's tip, at 64.
        half: 14,
        node: (
          <g className="bc-sway">
            <path d={`M48.5 ${stalk.foot}L47.5 ${stalk.top}`} style={line(INK.bamboo, stalk.width)} />
            <path d={`M45.2 ${t - 7.5}h5.2M44.8 ${t - 15}h5.2`} style={line(INK.bambooNode, 1.6)} />
            <path d={`M48.5 ${t - 15}C53 ${t - 19} 59 ${t - 20} 64 ${t - 17}C59 ${t - 13} 53 ${t - 13} 48.5 ${t - 15}Z`} style={fill(INK.leafLight)} />
            <path d={`M48.3 ${t - 8}C52 ${t - 10} 56 ${t - 10} 59 ${t - 8}C56 ${t - 5.5} 52 ${t - 5.5} 48.3 ${t - 8}Z`} style={fill(INK.leaf)} />
          </g>
        ),
      };
    }
    case 'headphones': {
      // The band is half an ellipse over the head, `r` tall from its ends.
      const r = s.ey - t + 7;
      const band = { y: s.ey - 3, width: 4.4 };
      const cup = { x: s.hw + 0.5, y: s.ey - 10, w: 11, h: 19 };
      return {
        top: band.y - r - band.width / 2,
        bottom: cup.y + cup.h,
        half: cup.x + cup.w / 2,
        node: (
          <g>
            <path d={`M${50 - s.hw + 1} ${band.y}A${s.hw - 1} ${r} 0 0 1 ${50 + s.hw - 1} ${band.y}`} style={line(INK.gear, band.width)} />
            <path
              d={`M${n(50 - s.hw * 0.45)} ${n(s.ey - r * 0.93)}A${s.hw - 1} ${r} 0 0 1 ${n(50 + s.hw * 0.45)} ${n(s.ey - r * 0.93)}`}
              style={line(c.light, 2.2)}
            />
            {[-1, 1].map((side) => (
              <g key={side}>
                <rect x={n(50 + side * cup.x - cup.w / 2)} y={cup.y} width={cup.w} height={cup.h} rx="5.5" style={fill(INK.gear)} />
                <rect x={n(50 + side * cup.x - (side < 0 ? -1.5 : 4.5))} y={s.ey - 6.5} width="3" height="12" rx="1.5" style={fill(c.light)} />
              </g>
            ))}
          </g>
        ),
      };
    }
    case 'bowtie': {
      const y = Math.min(s.ey + 17, 86);
      return {
        // Its wings' curves reach just past y +- 5.5.
        top: y - 6,
        bottom: y + 6,
        half: 12,
        node: (
          <g>
            <path
              d={`M50 ${y}L41 ${y - 5.5}C39 ${y - 6.5} 38 ${y - 5} 38 ${y - 3}V${y + 3}C38 ${y + 5} 39 ${y + 6.5} 41 ${y + 5.5}ZM50 ${y}L59 ${y - 5.5}C61 ${y - 6.5} 62 ${y - 5} 62 ${y - 3}V${y + 3}C62 ${y + 5} 61 ${y + 6.5} 59 ${y + 5.5}Z`}
              style={fill(INK.gear)}
            />
            <rect x="47" y={n(y - 3.2)} width="6" height="6.4" rx="2" style={{ fill: INK.gear, stroke: c.base, strokeWidth: 1.2 }} />
          </g>
        ),
      };
    }
  }
}

function Glasses({ s }: { s: ShapeGeometry }) {
  const gr = n(Math.min(8.4, s.sp - 1.2));
  const lx = 50 - s.sp;
  const rx = 50 + s.sp;
  const ey = s.ey;
  const arc = (cx: number) =>
    `M${n(cx - gr * 0.5)} ${n(ey - gr * 0.35)}A${n(gr * 0.6)} ${n(gr * 0.6)} 0 0 1 ${n(cx - gr * 0.1)} ${n(ey - gr * 0.62)}`;
  return (
    <g>
      <circle cx={lx} cy={ey} r={gr} style={fill(INK.glint, 0.16)} />
      <circle cx={rx} cy={ey} r={gr} style={fill(INK.glint, 0.16)} />
      <path
        d={`M${n(lx + gr - 0.4)} ${ey - 1}Q50 ${ey - 4.5} ${n(rx - gr + 0.4)} ${ey - 1}M${n(lx - gr + 0.4)} ${ey - 1.5}L${50 - s.hw + 7} ${ey - 3}M${n(rx + gr - 0.4)} ${ey - 1.5}L${50 + s.hw - 7} ${ey - 3}`}
        style={line(INK.eye, 2.2)}
      />
      <circle cx={lx} cy={ey} r={gr} style={{ fill: 'none', stroke: INK.eye, strokeWidth: 2.4 }} />
      <circle cx={rx} cy={ey} r={gr} style={{ fill: 'none', stroke: INK.eye, strokeWidth: 2.4 }} />
      <path d={`${arc(lx)}${arc(rx)}`} style={line(INK.glint, 1.3, 0.55)} />
    </g>
  );
}

export interface BotCharacterProps {
  /** A valid look: stored data goes through `readLook` first, which settles
   *  every part this build does not know. */
  look: CharacterLook;
  /** Its box, in px. */
  size: number;
  state?: BotCharacterState;
  /** Seconds into its loops, so bots side by side do not blink in step. */
  phase?: number;
  className?: string;
  reaction?: 'smile' | 'delight';
}

export function BotCharacter({ look, size, state = 'idle', phase = 0, className, reaction }: BotCharacterProps) {
  const gid = `bc${useId().replace(/[^\w-]/g, '')}`;
  const shape = look.shape;
  const s = SHAPES[shape];
  const c = HUE_FILL[look.hue];
  const compact = size <= COMPACT_MAX;
  const panda = look.kit === 'panda';
  const patch = look.hue === 'ink' ? INK.snow : INK.patch;
  const patchEdge = look.hue === 'ink' ? INK.snowEdge : INK.patchEdge;
  const eyeColor = panda && look.hue !== 'ink' ? INK.eyeLight : INK.eye;
  const [earDx, earY] = EARS[shape];
  const front = FRONT.has(look.accessory);
  // Glasses are drawn over the eyes, after the face.
  const worn = look.accessory === 'none' || look.accessory === 'glasses' ? null : wear(look.accessory, s, shape, c);
  const eye = (x: number) => (
    <g transform={`translate(${x} ${s.ey})`}>
      <g className="bc-e">
        <g className="bc-ex">
          <Eye kind={look.eyes} state={reaction ? 'hello' : state} glint={!compact} color={eyeColor} panda={panda} />
        </g>
      </g>
    </g>
  );
  const style = phase ? ({ '--bot-phase': `${-n(phase)}s` } as CSSProperties) : undefined;
  return (
    <svg
      className={cn('bot-ch', `bc-st-${state}`, compact && 'bc-cp', className)}
      viewBox={compact ? compactView(worn) : worn ? VIEW_FULL : VIEW_BARE}
      width={size}
      height={size}
      aria-hidden="true"
      focusable="false"
      data-testid="bot-character"
      data-state={state}
      style={style}
    >
      {!compact && (
        <>
          <defs>
            <radialGradient id={gid}>
              <stop offset="0" style={{ stopColor: INK.ground, stopOpacity: 0.42 }} />
              <stop offset="0.55" style={{ stopColor: INK.ground, stopOpacity: 0.16 }} />
              <stop offset="1" style={{ stopColor: INK.ground, stopOpacity: 0 }} />
            </radialGradient>
          </defs>
          <g className="bc-gnd" data-part="ground">
            <ellipse cx="54" cy="89.5" rx="32" ry="6.2" style={{ fill: `url(#${gid})` }} />
            <ellipse cx="51.5" cy="89.4" rx="18" ry="2.4" style={fill(INK.ground)} opacity="0.3" />
          </g>
        </>
      )}
      <g className="bc-bd">
        {panda && (
          <g data-part="ears">
            {[50 - earDx, 50 + earDx].map((x) => (
              <circle key={x} cx={x} cy={earY} r="9.5" style={{ fill: patch, stroke: patchEdge, strokeWidth: 1.2 }} />
            ))}
          </g>
        )}
        {!front && worn && <g data-part="accessory">{worn.node}</g>}
        <path
          d={s.d}
          data-part="body"
          style={look.hue === 'snow' ? { fill: c.base, stroke: c.shade, strokeWidth: 1.2 } : fill(c.base)}
        />
        {reaction === 'delight' && look.accessory === 'sprout' && (
          <g transform={`translate(50 ${s.top - 22})`}>
            <path d="M0 13V0" style={line(INK.leafStem, 2)} />
            <g className="bc-flower">
              {[0, 60, 120, 180, 240, 300].map((angle) => (
                <ellipse key={angle} cy="-6" rx="4" ry="6" transform={`rotate(${angle})`} style={fill(HUE_FILL.rose.light)} />
              ))}
              <circle r="5" style={fill(HUE_FILL.ochre.base)} />
            </g>
          </g>
        )}
        {front && worn && <g data-part="accessory">{worn.node}</g>}
        {look.face && (
          <>
            {panda && (
              <g data-part="patches">
                <ellipse cx={50 - s.sp} cy={s.ey + 1} rx="7.4" ry="9.4" style={fill(patch)} transform={`rotate(28 ${50 - s.sp} ${s.ey + 1})`} />
                <ellipse cx={50 + s.sp} cy={s.ey + 1} rx="7.4" ry="9.4" style={fill(patch)} transform={`rotate(-28 ${50 + s.sp} ${s.ey + 1})`} />
              </g>
            )}
            <g className="bc-ey" data-part="eyes">
              {eye(50 - s.sp)}
              {eye(50 + s.sp)}
            </g>
          </>
        )}
        {look.accessory === 'glasses' && <g data-part="accessory"><Glasses s={s} /></g>}
      </g>
      {reaction === 'delight' && look.accessory !== 'sprout' && (
        look.accessory === 'santa' ? (
          <g className="bc-flurry">
            {[[6, 23], [93, 46], [9, 70], [87, 83]].map(([x, y], i) => (
              <g key={i} transform={`translate(${x} ${y})`}>
                <path d="M0 -8V8M-7 -4L7 4M-7 4L7 -4" style={line(HUE_FILL.blue.light, 3)} />
                <circle r="3" style={fill(INK.glint)} />
              </g>
            ))}
          </g>
        ) : <path d={starPath(8, 24, 1) + starPath(90, 14, 1.35)} style={fill(HUE_FILL.ochre.light)} />
      )}
      {state === 'working' && !compact && (
        <g className="bc-orb">
          <circle cx="50" cy={s.top - 4} r="3.2" style={{ fill: c.light, stroke: c.shade, strokeWidth: 1.2 }} />
        </g>
      )}
      {state === 'sleeping' && !compact && (
        <g className="bc-zz" style={fill(INK.zz)}>
          <text x="74" y={s.top + 4} fontSize="11">z</text>
          <text x="74" y={s.top + 4} fontSize="9">z</text>
        </g>
      )}
    </svg>
  );
}
