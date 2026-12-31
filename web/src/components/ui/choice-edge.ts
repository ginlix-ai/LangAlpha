/**
 * The edge of a box the user picks: faint at rest, firmer under the pointer,
 * full ink once picked. The edge is the only sign, with the mark where there is
 * one: a grey fill reads as disabled, and takes the text on it under 4.5:1
 * (DESIGN.md § Accent discipline). What the box stands on is the caller's.
 */
export function choiceEdge(picked: boolean, { disabled = false }: { disabled?: boolean } = {}): string {
  if (picked) return 'border-[var(--color-shell-ink,var(--color-text-primary))]';
  const rest = 'border-[var(--color-shell-edge,var(--color-border-muted))]';
  return disabled ? rest : `${rest} hover:border-[var(--color-shell-edge-hover,var(--color-border-strong))]`;
}
