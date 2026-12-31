/** The Macs, in millimetres from Apple's own front shots, so the small parts land where the real ones do. */
import type { MachineState } from './machine';
import { Body, CastShadow, Figure, Halo, Led, rp, useClipId } from './parts';
import { Screen } from './screens';

interface MacProps {
  state: MachineState;
  label: string;
}

/**
 * 14-inch MacBook Pro, drawn the way Apple draws its own (the `macbook` SF
 * Symbol): the lid narrower than the base it stands on, rather than the true
 * elevation, where the two are one width and read as a box on a box. Feet,
 * the base with its thumb scoop, the hinge, the lid with its notch.
 */
export function MacBook({ state, label }: MacProps) {
  const W = 312.6;
  const LW = 262;
  const L = 178;
  const lx = (W - LW) / 2;
  const foot = 1.4;
  const bh = 10.6;
  const by = -(foot + bh);
  const hy = by - 1.8;
  const cx = W / 2;
  const bezel = 5;
  const sx = lx + bezel;
  const sy = hy - L + bezel;
  const sw = LW - 2 * bezel;
  // The base: flat across the top, its underside drawn in along a long curve.
  const base = `M0 ${by + 1.4}Q0 ${by} 1.4 ${by}H${W - 1.4}Q${W} ${by} ${W} ${by + 1.4}V${by + 3.6}Q${W} ${by + bh} ${W - 17} ${by + bh}H17Q0 ${by + bh} 0 ${by + 3.6}Z`;
  const scoop = `M${cx - 23} ${by}q0.4 4 4.4 4h37.2q4 0 4.4 -4`;
  return (
    <Figure box={[0, hy - L, W, 3]} label={label}>
      <Halo cx={cx} rx={W / 2 - 6} ry={2.8} />
      <rect x={30} y={-foot - 0.6} width={30} height={foot + 0.6} rx={0.7} className="ma-foot" />
      <rect x={W - 60} y={-foot - 0.6} width={30} height={foot + 0.6} rx={0.7} className="ma-foot" />
      <path className="ma-s0" d={rp(lx + 10, hy - 1, LW - 20, 3.4, 0)} />
      <Body x={0} y={by} w={W} h={bh} side={20} bevel={1.6} d={base} />
      <path className="ma-s0" d={`${scoop}Z`} />
      <path className="ma-edge ma-edge-mid" d={scoop} />
      <Body x={lx} y={hy - L} w={LW} h={L} rt={10.5} rb={2.4} tone="s2" />
      <path className="ma-glass" d={rp(lx + 1.3, hy - L + 1.3, LW - 2.6, L - 2.6, 9.2, 1.4)} />
      <Screen x={sx} y={sy} w={sw} h={L - bezel - 8.5} state={state} system="mac" rt={5.6} />
      <path className="ma-glass" d={`M${cx - 17} ${sy - 0.4}q1.6 0 1.6 1.6v3.4q0 2.4 2.4 2.4h26q2.4 0 2.4 -2.4v-3.4q0 -1.6 1.6 -1.6Z`} />
      <circle cx={cx} cy={sy + 3} r={1} className="ma-camera" />
    </Figure>
  );
}

/** A stand seen front on: a sheet of aluminium with its cable hole, in the shade of the display above. */
function Stand({ w, top, foot, hole }: { w: number; top: number; foot: number; hole: number }) {
  return (
    <>
      <Halo cx={0} rx={foot / 2 + 4} ry={2.8} />
      <Body x={-w / 2} y={top} w={w} h={-top - 3} rt={0} rb={0} side={w * 0.14} line="lo" />
      <CastShadow x={-w / 2} y={top} w={w} h={11} />
      {hole > 0 && (
        <>
          <circle cx={0} cy={top + hole + 13} r={hole} className="ma-hole" />
          <circle cx={0} cy={top + hole + 13} r={hole} className="ma-edge ma-edge-lo" />
        </>
      )}
      <Body x={-foot / 2} y={-5} w={foot} h={5} rt={1.6} rb={1} bevel={1.2} tone="s2" />
    </>
  );
}

/** 24-inch iMac: 547 across, the light surround, the chin under its glass and a thin stand. */
export function IMac({ state, label }: MacProps) {
  const pw = 547;
  const px = -pw / 2;
  const chin = 50;
  const b = 13;
  const sw = pw - 2 * b;
  const sh = (sw * 9) / 16;
  const ph = b + sh + b + chin;
  const pb = -88;
  const py = pb - ph;
  return (
    <Figure box={[px, py, -px, 4]} label={label}>
      <Stand w={128} top={pb - 2} foot={134} hole={0} />
      <Body x={px} y={py} w={pw} h={ph} rt={11} rb={11} bevel={2.4} />
      <path className="ma-top" d={rp(px + 1, py + 1, pw - 2, ph - chin - 1, 10, 0)} />
      <path className="ma-ln" d={`M${px} ${pb - chin}H${-px}`} />
      <path className="ma-edge ma-edge-mid" d={rp(px, py, pw, ph, 11)} />
      <Screen x={px + b} y={py + b} w={sw} h={sh} state={state} system="mac" rt={1.5} rb={1.5} />
      <path className="ma-edge ma-edge-mid" d={rp(px + b, py + b, sw, sh, 1.5)} />
      <circle cx={0} cy={py + b / 2} r={1.9} className="ma-camera" />
    </Figure>
  );
}

/** Studio Display: a 623 × 362 panel on its arm. */
function StudioDisplay({ state }: { state: MachineState }) {
  const pw = 623;
  const ph = 362;
  const pb = -117;
  const px = -pw / 2;
  const b = 13;
  return (
    <>
      <Stand w={140} top={pb - 4} foot={156} hole={12.5} />
      <Body x={px} y={pb - ph} w={pw} h={ph} rt={10} tone="s2" />
      <path className="ma-glass" d={rp(px + 2.4, pb - ph + 2.4, pw - 4.8, ph - 4.8, 8)} />
      <Screen x={px + b} y={pb - ph + b} w={pw - 2 * b} h={ph - 2 * b} state={state} system="mac" />
      <circle cx={0} cy={pb - ph + 7.6} r={1.6} className="ma-camera" />
    </>
  );
}

/** A Mac Studio (197 × 95) or, smaller, a Mac mini (127 × 50), standing at x0. */
function MacBox({ x0, state, mini }: { x0: number; state: MachineState; mini: boolean }) {
  const id = useClipId();
  const W = mini ? 127 : 197;
  const H = mini ? 50 : 95;
  const fh = mini ? 4.5 : 8.5;
  const bh = H - fh;
  // The ports, at their real places along the front; the light at its far end.
  const py = -fh - bh * (mini ? 0.4 : 0.27);
  const slot = mini ? { w: 3.4, h: 9 } : { w: 3.8, h: 10.5 };
  const at = mini ? [18, 32] : [28, 43];
  const inset = mini ? 14 : 8;
  const foot = rp(x0 + inset, -fh - 1, W - 2 * inset, fh + 1, 0, mini ? 2 : 3);
  return (
    <>
      <Halo cx={x0 + W / 2} rx={W / 2 + 2} ry={2.8} />
      <clipPath id={id}>
        <path d={foot} />
      </clipPath>
      <path className="ma-s0" d={foot} />
      {!mini && (
        // The ring of holes the air comes in by, close enough to read as a tone.
        <g clipPath={`url(#${id})`} className="ma-vent">
          {Array.from({ length: 45 }, (_, i) => (
            <path key={i} d={`M${x0 + 10 + i * 4} ${-fh + 1.6}v${fh - 3.4}`} />
          ))}
        </g>
      )}
      <path className="ma-edge ma-edge-mid" d={foot} />
      <Body x={x0} y={-H} w={W} h={bh} rt={mini ? 6 : 8} rb={mini ? 4 : 5} side={mini ? 17 : 24} bevel={2} />
      {at.map((x) => (
        <rect key={x} x={x0 + x} y={py - slot.h / 2} width={slot.w} height={slot.h} rx={slot.w / 2} className="ma-port" />
      ))}
      {mini ? (
        <circle cx={x0 + 48} cy={py} r={2.5} className="ma-port" />
      ) : (
        <rect x={x0 + 60} y={py - 1.7} width={29} height={3.4} rx={1.2} className="ma-port" />
      )}
      <Led x={x0 + W - (mini ? 20 : 30)} y={py} state={state} r={2.6} />
    </>
  );
}

/** A Mac mini or Mac Studio under its display, beside the stand and aligned to the right edge. */
export function MacDesk({ state, label, mini }: MacProps & { mini: boolean }) {
  return (
    <Figure box={[-311.5, -479, 311.5, 4]} label={label}>
      <StudioDisplay state={state} />
      <MacBox x0={(mini ? 290 : 306) - (mini ? 127 : 197)} state={state} mini={mini} />
    </Figure>
  );
}
