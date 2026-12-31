/**
 * A hosted computer: a plain box on a desk with a mesh front, our own shape
 * and no maker's product. Its spec is its proportions rather than parts to
 * count, so a box of any size is as quiet as the smallest one:
 *
 *   the upper mesh grows with the processors
 *   the lower mesh grows with the memory
 *   the box grows wider with the disk
 *
 * Every size shares one stage, so a bigger spec is a bigger box beside a
 * smaller one, and a change of size is the same box growing into the next.
 */
import { useEffect, useRef, useState } from 'react';

import { animate } from '@/lib/framer';
import { TWEEN } from '@/lib/motion';
import { prefersReducedMotion } from '@/lib/reducedMotion';
import type { ComputerSize } from '@/types/api';

import type { MachineState } from './machine';
import { Body, Halo, Led, rp, useClipId } from './parts';

/** The parts a spec is made of, for a form to pick one out. */
export type MachinePart = 'cpu' | 'memory' | 'disk';

/** The mesh's pitch. A panel is a whole number of holes each way, so its edge never cuts one. */
const HOLE = 2.2;
const FOOT = 4;
/** The face around the mesh, and below it, where the name and the light are. */
const RIM = 12;
const CHIN = 22;
const BETWEEN = 6;

/** Rows of holes in a mesh, and holes across the box, at the smallest and largest size drawn. */
const ROWS = [3, 24] as const;
const COLUMNS = [48, 94] as const;
/** The sizes those stand for. One past them is drawn as the nearest. */
const CPU = [1, 16] as const;
const MEMORY = [2, 32] as const;
const DISK = [5, 200] as const;

/** Holes for `value`: a fourth root, so doubling a small machine shows as plainly as doubling a large one. */
function holes(value: number, [low, high]: readonly [number, number], [least, most]: readonly [number, number]): number {
  const root = (v: number) => v ** 0.25;
  const share = (root(Math.min(high, Math.max(low, value))) - root(low)) / (root(high) - root(low));
  return Math.round(least + (most - least) * share);
}

/** `[upper mesh, lower mesh, width of both]`, moving to a new size as a panel folds. */
function useGlide(target: readonly [number, number, number]): readonly [number, number, number] {
  const [shown, setShown] = useState(target);
  const at = useRef(target);
  const [cpu, memory, width] = target;
  useEffect(() => {
    const from = at.current;
    const to = [cpu, memory, width] as const;
    if (from.every((v, i) => v === to[i])) return;
    const move = (share: number) => {
      at.current = [0, 1, 2].map((i) => from[i] + (to[i] - from[i]) * share) as unknown as typeof to;
      setShown(at.current);
    };
    if (prefersReducedMotion()) {
      move(1);
      return;
    }
    const run = animate(0, 1, { ...TWEEN.fold, onUpdate: move });
    return () => run.stop();
  }, [cpu, memory, width]);
  return shown;
}

/** A mesh panel. Its holes are a pattern set from its own corner, since a large front has thousands. */
function Mesh({ x, y, w, h, back }: { x: number; y: number; w: number; h: number; back: boolean }) {
  const id = useClipId();
  const d = rp(x, y, w, h, Math.min(4, h / 2.4));
  return (
    <g className="hm-mesh" data-back={back || undefined}>
      <pattern id={id} x={x} y={y} width={HOLE} height={HOLE} patternUnits="userSpaceOnUse">
        <circle cx={HOLE / 2} cy={HOLE / 2} r={0.55} className="ma-grille" />
      </pattern>
      <path className="ma-s1" d={d} />
      <path d={d} fill={`url(#${id})`} />
      <path className="ma-edge ma-edge-lo" d={d} />
    </g>
  );
}

interface HostedMachineProps {
  spec: ComputerSize;
  state: MachineState;
  brand: string;
  label: string;
  /** The part to pick out, the others stepping back. */
  part?: MachinePart | null;
}

const STAGE_W = COLUMNS[1] * HOLE + 2 * RIM + 24;
const STAGE_H = FOOT + CHIN + 2 * ROWS[1] * HOLE + BETWEEN + RIM + 12;

export function HostedMachine({ spec, state, brand, label, part = null }: HostedMachineProps) {
  const [cpu, memory, mesh] = useGlide([
    holes(spec.cpu, CPU, ROWS) * HOLE,
    holes(spec.memory_gib, MEMORY, ROWS) * HOLE,
    holes(spec.disk_gib, DISK, COLUMNS) * HOLE,
  ]);
  const w = mesh + 2 * RIM;
  const h = RIM + cpu + BETWEEN + memory + CHIN;
  const x = -w / 2;
  const top = -FOOT - h;
  return (
    <svg className="machine-art hosted-machine" viewBox={`${-STAGE_W / 2} ${-STAGE_H} ${STAGE_W} ${STAGE_H + 8}`} width={STAGE_W} height={STAGE_H + 8} role="img" aria-label={label} data-state={state}>
      <Halo cx={0} rx={w / 2 + 4} ry={3} />
      <rect x={x + w * 0.08} y={-FOOT} width={w * 0.13} height={FOOT} rx={1.2} className="ma-foot" />
      <rect x={-x - w * 0.21} y={-FOOT} width={w * 0.13} height={FOOT} rx={1.2} className="ma-foot" />
      <Body x={x} y={top} w={w} h={h} rt={Math.min(10, h * 0.12)} rb={6} side={w * 0.112} />
      <Mesh x={x + RIM} y={top + RIM} w={mesh} h={cpu} back={part === 'memory' || part === 'disk'} />
      <Mesh x={x + RIM} y={top + RIM + cpu + BETWEEN} w={mesh} h={memory} back={part === 'cpu' || part === 'disk'} />
      <text className="ma-etch" x={x + RIM} y={-FOOT - 9} fontSize={5.4}>{brand}</text>
      <Led x={-x - RIM - 6} y={-FOOT - 10.8} state={state} r={1.6} />
    </svg>
  );
}
