import refusalParts from 'virtual:packs/refusals';
import i18n from '@/i18n';
import { mergeNamespaced } from '@/packs/merge';

/**
 * The packs' words for their own refusal codes, `<pack>.<name>`, from the
 * build's packs: words are copy, and copy follows the build. A module apart
 * from `errors.ts` so the table's merge, which refuses a bad key, is one
 * registry `load.test.ts` names.
 */
const WORDS = mergeNamespaced(
  'refusals',
  refusalParts.map(({ pack, part }) => ({ pack, entries: part.words })),
);

/**
 * A `t`: the caller's own from `useTranslation` where it has one, since words
 * formatted during render must follow a language switch, which the module
 * instance gives a memoized render no way to see.
 */
export type Translate = (key: string, options?: Record<string, unknown>) => string;

const moduleTranslate: Translate = (key, options) => i18n.t(key, options);

// A value with braces stands in the text as itself: i18next scans what it
// substituted again, so `{{brand}}` in a value would be filled in. Such a
// value goes in as a placeholder no text holds and is put back after.
const NEEDS_PLACEHOLDER = /[{}]/;
const placeholder = (index: number) => `${index}`;

/**
 * A pack's words for a refusal's `detail`, or null when the code is none a
 * pack words or the catalog lacks the key, so the caller shows what it
 * showed before. The detail's string, number and boolean fields fill the
 * key's variables and nothing else: a field named `ns`, `lng` or `replace`
 * is a value, never an option to i18next. `count` is the one option a field
 * sets, when it is a number, so a key can have plural forms. `{{brand}}` is
 * always the app's.
 */
export function packRefusalWords(detail: unknown, t: Translate = moduleTranslate): string | null {
  if (!detail || typeof detail !== 'object' || Array.isArray(detail)) return null;
  const fields = detail as Record<string, unknown>;
  const code = fields.code;
  if (typeof code !== 'string' || !Object.hasOwn(WORDS, code)) return null;
  const wording = WORDS[code];
  let key: string;
  try {
    key = typeof wording === 'function' ? wording(fields) : wording;
  } catch {
    // A pack's choice failing must not hide the server's own message.
    return null;
  }
  const replace: Record<string, string | number | boolean> = {};
  const literal: [string, string][] = [];
  for (const [name, value] of Object.entries(fields)) {
    if (name === 'brand') continue;
    if (typeof value === 'string' && NEEDS_PLACEHOLDER.test(value)) {
      const slot = placeholder(literal.length);
      literal.push([slot, value]);
      replace[name] = slot;
    } else if (typeof value === 'string' || typeof value === 'number' || typeof value === 'boolean') {
      replace[name] = value;
    }
  }
  const count = typeof fields.count === 'number' ? fields.count : undefined;
  // The main catalog, whatever namespace the caller's `t` was made for; and a
  // key with plural forms alone exists only for a count.
  if (!i18n.exists(key, { ns: 'translation', count })) return null;
  let words = t(key, { ns: 'translation', replace, count });
  for (const [slot, value] of literal) words = words.split(slot).join(value);
  return words;
}
