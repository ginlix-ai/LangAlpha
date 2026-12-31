/**
 * The machine a computer runs on, drawn front on for the Computers dialog.
 * One the user brings is a likeness (macs.tsx) or the plain form of its kind
 * (pcs.tsx); a hosted one is a box of our own, sized by its spec
 * (HostedMachine.tsx). Each scales to fit: hairlines keep their 0.6px.
 *
 * The drawing carries its own shading (DESIGN.md § Illustrations): flat tones
 * from tokens.css, lit from the upper left, never a gradient. The one colour
 * in it is the machine's light, which says what its status line says.
 */
import type { ComputerSize, ResourceTier } from '@/types/api';

import { HostedMachine, type MachinePart } from './HostedMachine';
import type { MachineArtKind, MachineState } from './machine';
import { IMac, MacBook, MacDesk } from './macs';
import { rp } from './parts';
import { LinuxDesk, WindowsLaptop } from './pcs';
import './machineArt.css';

interface MachineArtProps {
  art: MachineArtKind;
  state: MachineState;
  /** What the drawing shows, for a screen reader. */
  label: string;
  /** Engraved on a cloud machine's front. */
  brand?: string;
  /** A cloud machine's named size, which stands in for `spec` where its numbers are unknown. */
  tier?: ResourceTier;
  /** A cloud machine's numbers, which size its box. */
  spec?: ComputerSize | null;
  /** The part of a cloud machine to pick out. */
  part?: MachinePart | null;
}

/** What each named size is drawn as until the provider's own numbers are read. */
const TIER_SPEC: Record<ResourceTier, ComputerSize> = {
  standard: { cpu: 1, memory_gib: 2, disk_gib: 5 },
  performance: { cpu: 2, memory_gib: 4, disk_gib: 10 },
  max: { cpu: 2, memory_gib: 8, disk_gib: 10 },
  xlarge: { cpu: 4, memory_gib: 8, disk_gib: 20 },
};

export function MachineArt({ art, state, label, brand = '', tier = 'standard', spec, part }: MachineArtProps) {
  switch (art) {
    case 'cloud':
      return <HostedMachine spec={spec ?? TIER_SPEC[tier]} part={part} state={state} brand={brand.toUpperCase()} label={label} />;
    case 'macbook':
      return <MacBook state={state} label={label} />;
    case 'imac':
      return <IMac state={state} label={label} />;
    case 'macMini':
    case 'macStudio':
      return <MacDesk state={state} label={label} mini={art === 'macMini'} />;
    case 'windows':
      return <WindowsLaptop state={state} label={label} />;
    case 'linux':
      return <LinuxDesk state={state} label={label} />;
  }
}

/**
 * A machine the user brings, before it is reached: the two it could turn out
 * to be, a laptop and a Linux desk, as dashed outlines on one floor.
 */
export function MachineGhost() {
  const lid = rp(14, -99, 132, 91, 7, 1.5);
  return (
    <svg className="machine-art machine-ghost" viewBox="-6 -130 438 136" width={438} height={136} aria-hidden="true">
      <path d={lid} />
      <path d={rp(22, -90, 116, 78, 3, 0)} />
      <path d={rp(0, -6, 160, 6, 1.5, 3)} />
      <path d={rp(204, -124, 152, 94, 4)} />
      <path d={`M272 -30V-4M290 -30V-4`} />
      <path d={rp(250, -4, 62, 4, 1.5, 1)} />
      <path d={rp(372, -124, 54, 124, 4, 2)} />
      <path d="M382 -112h12" />
      <circle cx={414} cy={-110} r={3.5} />
    </svg>
  );
}

