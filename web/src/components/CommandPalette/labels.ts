import { packKind } from './packKinds';
import { isTermLens, type Kind, type Lens, type Place, type ViewSpec } from './types';

type T = (key: string, options?: Record<string, unknown>) => string;

/** A kind as the field names it, in its chip or at its end. */
export function kindLabel(kind: Kind, t: T): string {
  return packKind(kind)?.words(t).kind ?? t(`commandPalette:palette.scope.kinds.${kind}`);
}

/** What the prefix hint says beside a kind's prefix. */
export function prefixLabel(kind: Kind, t: T): string {
  return packKind(kind)?.words(t).prefix ?? t(`commandPalette:palette.prefixes.${kind}`);
}

/** A drilled-in view, named at the field's end: its kind, or the term it is about. */
export function lensLabel(lens: Lens, t: T): string {
  return isTermLens(lens) ? lens.term : kindLabel(lens.kind, t);
}

const placeName = (place: Place) => (place.kind === 'workspace' ? place.name : place.title);

/** What the field's chips say: the place searched within, then the kind its prefix narrows it to. */
export function scopeChips(scope: ViewSpec, t: T): string[] {
  const kind = scope.lens && !isTermLens(scope.lens) && scope.lens.via === 'prefix' ? scope.lens.kind : null;
  return [...(scope.place ? [placeName(scope.place)] : []), ...(kind ? [kindLabel(kind, t)] : [])];
}

/** The field's name for a screen reader, which the chips' words are hidden from. */
export function fieldLabel(chips: readonly string[], t: T): string {
  if (chips.length === 0) return t('commandPalette:palette.label');
  if (chips.length === 2) return t('commandPalette:palette.scope.kindIn', { kind: chips[1], place: chips[0] });
  return t('commandPalette:palette.scope.label', { scope: chips[0] });
}

export function placeholder({ place, lens }: ViewSpec, t: T): string {
  if (isTermLens(lens)) return packKind(lens.of)?.about?.words(lens.term, t).placeholder ?? t('commandPalette:palette.placeholder');
  if (lens) return packKind(lens.kind)?.words(t).placeholder ?? t(`commandPalette:palette.scope.placeholders.${lens.kind}`);
  if (place?.kind === 'workspace') return t('commandPalette:palette.scope.workspacePlaceholder');
  if (place?.kind === 'thread') return t('commandPalette:palette.scope.threadPlaceholder');
  return t('commandPalette:palette.placeholder');
}
