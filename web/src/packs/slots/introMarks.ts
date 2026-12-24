import type { ComponentType } from 'react';

/**
 * The marks a pack draws inside base intro scenes, from
 * `src/packs/<name>/slots/introMarks.ts`. Read by the scenes' chart parts
 * alone, so a mark lands in their chunks rather than the intro registry's.
 * `Ticker` leads a listing's symbol where a scene prints one; with none the
 * symbol is printed alone.
 */
export interface IntroMarksPart {
  Ticker?: ComponentType<{ symbol: string }>;
}
