/**
 * Copy about the machine the desktop app runs on, which is a Mac or a PC.
 *
 * Every such key is written for a Mac. Where a PC reads differently, even by
 * the one word, the catalog holds the PC's sentence beside it as `<key>_pc`,
 * which i18next picks by its `context`. A component asks for its `t` here and
 * calls it as ever, so this is the only place that decides which is read, and
 * a key with no `_pc` reads the same on both. A machine seen from anywhere
 * else is worded from its own row, never by this.
 */
import { useTranslation } from 'react-i18next';

import { appOnPc } from './desktop';

type Translate = ReturnType<typeof useTranslation>['t'];

const PC = { context: 'pc' };

/** `t`, reading a key's PC words in the desktop app on a PC; the same `t` everywhere else. */
export function hereT(t: Translate): Translate {
  if (!appOnPc()) return t;
  const worded = (key: string, second?: string | object, third?: object) =>
    (typeof second === 'string' ? t(key, second, { ...PC, ...third }) : t(key, { ...PC, ...second }));
  // With the namespace and language it is fixed to, which <Trans> reads off it.
  return Object.assign(worded, t) as unknown as Translate;
}

/** `useTranslation`'s `t` for copy about the machine this app runs on. */
export function useHereT(ns?: string): Translate {
  const { t } = useTranslation(ns);
  return hereT(t);
}
