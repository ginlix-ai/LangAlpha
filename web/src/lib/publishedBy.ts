import type { TFunction } from 'i18next';

/** A surface's words for who published something: the viewer, a named publisher, one with no name. Each takes `date`. */
export interface BylineKeys {
  you: string;
  /** Takes `name` too. */
  named: string;
  unnamed: string;
}

/** Who published something and when, in a surface's own words: by the viewer, by name, or with no name known. */
export function publishedBy(t: TFunction, keys: BylineKeys, who: { yours: boolean; name: string | null }, date: string): string {
  if (who.yours) return t(keys.you, { date });
  return who.name ? t(keys.named, { name: who.name, date }) : t(keys.unnamed, { date });
}
