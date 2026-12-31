/**
 * The machine a form is about to make, drawn in a framed ground at its top:
 * the New computer form's pick, and the spec a Change spec moves to. What it
 * draws comes from `hostedPreview` or `ownPreview` (machine.ts), so one frame
 * serves every pick and a new pick crossfades in, a hosted one to one the
 * user brings included.
 */
import type { ReactNode } from 'react';

import { SwapCell } from '@/components/ui/crossfade';
import type { ComputerSize } from '@/types/api';

import { knownTier } from '../tierUi';
import { ArtFrame } from './ArtFrame';
import { MachineArt, MachineGhost } from './MachineArt';
import type { MachinePart } from './HostedMachine';
import type { PreviewMachine } from './machine';

export function MachinePreview({ machine }: { machine: PreviewMachine }) {
  const { art, name, detail, brand, tier, spec } = machine;
  return (
    <ArtFrame className="is-preview" tl={name} tr={detail} data-testid="new-computer-preview">
      <SwapCell
        swapKey={art ? `${art}:${tier ?? ''}:${brand}` : 'pending'}
        as="div"
        className="h-full w-full [grid-template-rows:minmax(0,1fr)]"
        layerClassName="flex h-full min-h-0 items-end justify-center"
      >
        {art ? (
          <MachineArt art={art} state="off" brand={brand} tier={knownTier(tier) ?? undefined} spec={spec} label={name} />
        ) : (
          // The corner says what this is; the outlines only show it.
          <MachineGhost />
        )}
      </SwapCell>
    </ArtFrame>
  );
}

/**
 * The stage beside a form's dials: the machine they describe, growing
 * and shrinking as they move. One machine throughout, so nothing crossfades.
 */
export function MachineStage({ brand, name, spec, part, on = false, foot }: {
  brand: string;
  name: string;
  spec: ComputerSize;
  part: MachinePart | null;
  /** It is running now, so its light is lit. */
  on?: boolean;
  /** What the size costs to run, under the machine. */
  foot?: ReactNode;
}) {
  return (
    <ArtFrame className="is-stage" tl={brand} tr={name} bl={foot} data-testid="machine-stage">
      <MachineArt art="cloud" state={on ? 'on' : 'off'} brand={brand} spec={spec} part={part} label={`${brand} ${name}`} />
    </ArtFrame>
  );
}
