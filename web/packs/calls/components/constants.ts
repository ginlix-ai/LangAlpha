import type { CSSProperties } from 'react';
import type { Language } from '../api';

/** The order the language picker lists its choices in. */
export const LANGUAGES: readonly Language[] = ['auto', 'en', 'zh', 'zh-TW', 'ja', 'ko', 'vi', 'fr', 'de', 'es'];

/** Figures: mono, with tabular numerals so digits align. */
export const MONO: CSSProperties = {
  fontFamily: "'JetBrains Mono', 'Menlo', monospace",
  fontVariantNumeric: 'tabular-nums',
};

/** The browser's zone, which pasted times without one are read in. */
export function browserZone(): string {
  try {
    return Intl.DateTimeFormat().resolvedOptions().timeZone || 'UTC';
  } catch {
    return 'UTC';
  }
}
