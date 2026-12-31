/**
 * The machines that run Windows or Linux. No maker's product: nothing the
 * server reads says which one it is, so each is the plain form of its kind,
 * told from the Macs by its build and from each other by what it runs.
 */
import type { MachineState } from './machine';
import { Body, CastShadow, Figure, Halo, Led, rp, useClipId } from './parts';
import { Screen } from './screens';

interface PcProps {
  state: MachineState;
  label: string;
}

/**
 * A Windows laptop: squarer than a Mac, the camera in a lip above the lid
 * rather than a notch below it, two hinges in the open, a wedge of a base
 * with its light and its vents on the front.
 */
export function WindowsLaptop({ state, label }: PcProps) {
  const W = 316;
  const LW = 270;
  const L = 184;
  const lx = (W - LW) / 2;
  const foot = 2.4;
  const bh = 12.5;
  const by = -(foot + bh);
  const hinge = 5;
  const lb = by - hinge + 1;
  const cx = W / 2;
  const b = 6;
  const base = `M0 ${by + 1.6}Q0 ${by} 1.6 ${by}H${W - 1.6}Q${W} ${by} ${W} ${by + 1.6}V${by + 5}L${W - 11} ${by + bh - 1}Q${W - 12.4} ${by + bh} ${W - 14} ${by + bh}H14Q12.4 ${by + bh} 11 ${by + bh - 1}L0 ${by + 5}Z`;
  const lip = `M${cx - 30} ${lb - L + 0.4}q3 0 4.4 -1.5t4.4 -1.5h42.4q3 0 4.4 1.5t4.4 1.5`;
  return (
    <Figure box={[0, lb - L - 3, W, 3]} label={label}>
      <Halo cx={cx} rx={W / 2 - 8} ry={3} />
      <rect x={34} y={-foot - 0.6} width={24} height={foot + 0.6} rx={0.8} className="ma-foot" />
      <rect x={W - 58} y={-foot - 0.6} width={24} height={foot + 0.6} rx={0.8} className="ma-foot" />
      {[lx + 26, lx + LW - 26 - 44].map((x) => (
        <Body key={x} x={x} y={lb - 1} w={44} h={hinge + 1} rt={0} rb={0} tone="s1" line="mid" />
      ))}
      <Body x={0} y={by} w={W} h={bh} side={16} bevel={1.8} d={base} />
      <path className="ma-ln" d={`M4 ${by + 5}H${W - 4}`} />
      <Led x={W - 46} y={by + 8.6} state={state} r={1.5} />
      <path className="ma-s2" d={`${lip}Z`} />
      <path className="ma-edge ma-edge-mid" d={lip} />
      <Body x={lx} y={lb - L} w={LW} h={L} rt={4.5} rb={2} tone="s2" />
      <path className="ma-glass" d={rp(lx + 1.4, lb - L + 1.4, LW - 2.8, L - 2.8, 3.4, 1)} />
      <Screen x={lx + b} y={lb - L + b + 0.5} w={LW - 2 * b} h={L - b - 14} state={state} system="windows" rt={1} />
      <circle cx={cx} cy={lb - L + 3.4} r={1.2} className="ma-camera" />
    </Figure>
  );
}

const SLATS = 11;

/** A tower with a front of upright slats, the air drawn in between them. */
function Tower({ x, w, h, state }: { x: number; w: number; h: number; state: MachineState }) {
  const id = useClipId();
  const foot = 7;
  const y = -h;
  const bh = h - foot;
  const m = 13;
  const head = 34;
  const well = { x: x + m, y: y + head, w: w - 2 * m, h: bh - head - m };
  const pitch = well.w / SLATS;
  const frame = rp(well.x, well.y, well.w, well.h, 3);
  return (
    <>
      <Halo cx={x + w / 2} rx={w / 2 + 4} ry={3.6} />
      <rect x={x + 14} y={-foot - 1} width={30} height={foot + 1} rx={1.8} className="ma-foot" />
      <rect x={x + w - 44} y={-foot - 1} width={30} height={foot + 1} rx={1.8} className="ma-foot" />
      <Body x={x} y={y} w={w} h={bh} rt={7} rb={5} side={16} bevel={2.4} />
      <clipPath id={id}>
        <path d={frame} />
      </clipPath>
      <path className="ma-well" d={frame} />
      <g clipPath={`url(#${id})`}>
        {Array.from({ length: SLATS }, (_, i) => {
          const sx = well.x + i * pitch + pitch * 0.17;
          const sw = pitch * 0.66;
          return (
            <g key={i}>
              <rect x={sx} y={well.y} width={sw} height={well.h} className="ma-s2" />
              <rect x={sx} y={well.y} width={sw * 0.34} height={well.h} className="ma-top" />
              <rect x={sx + sw * 0.78} y={well.y} width={sw * 0.22} height={well.h} className="ma-s0" />
            </g>
          );
        })}
      </g>
      <path className="ma-edge ma-edge-mid" d={frame} />
      {[0, 1].map((i) => (
        <rect key={i} x={well.x + 2 + i * 21} y={y + head / 2 - 2.6} width={14} height={6} rx={1.3} className="ma-port" />
      ))}
      <rect x={well.x + 44} y={y + head / 2 - 1.8} width={9} height={4.4} rx={2.2} className="ma-port" />
      <circle cx={x + w - m - 9} cy={y + head / 2 + 0.6} r={8} className="ma-s2" />
      <circle cx={x + w - m - 9} cy={y + head / 2 + 0.6} r={8} className="ma-edge ma-edge-mid" />
      <Led x={x + w - m - 9} y={y + head / 2 + 0.6} state={state} r={3} />
    </>
  );
}

/** A Linux desk: a slim-edged monitor on a round neck, the tower beside it. */
export function LinuxDesk({ state, label }: PcProps) {
  const pw = 500;
  const ph = 296;
  const px = -pw / 2;
  const pb = -104;
  const b = 7;
  const tower = { x: -px + 22, w: 156, h: 346 };
  return (
    <Figure box={[px, pb - ph, tower.x + tower.w, 4]} label={label}>
      <Halo cx={0} rx={98} ry={3} />
      <Body x={-21} y={pb - 2} w={42} h={-pb - 4} rt={0} rb={0} side={13} tone="s2" line="mid" />
      <CastShadow x={-21} y={pb} w={42} h={10} />
      <Body x={-94} y={-7} w={188} h={7} rt={3} rb={1.6} bevel={1.6} />
      <Body x={px} y={pb - ph} w={pw} h={ph} rt={5} tone="s2" />
      <path className="ma-glass" d={rp(px + 1.8, pb - ph + 1.8, pw - 3.6, ph - 14, 4, 0)} />
      <Screen x={px + b} y={pb - ph + b} w={pw - 2 * b} h={ph - b - 17} state={state} system="linux" />
      <path className="ma-ln" d={`M${px} ${pb - 12}H${-px}`} />
      <Led x={-px - 18} y={pb - 6} state={state} r={2} />
      <Tower {...tower} state={state} />
    </Figure>
  );
}
