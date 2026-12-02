/**
 * The key a refusal's words are under, or a choice of key by what the refusal
 * carries (a sentence that names a limit only when the server sent one).
 */
export type RefusalWording = string | ((detail: Readonly<Record<string, unknown>>) => string);

/**
 * How a pack words its own refusals where base shows them, from
 * `src/packs/<name>/slots/refusals.ts`. Read under `api/errors.ts`, which
 * nearly every module imports, a pack's own included, so the file imports
 * types alone: a value import would close a cycle through it.
 */
export interface RefusalsPart {
  /**
   * An i18n key by the refusal's full code, `<pack>.<name>`, in the main
   * catalog (`+translation`), since base shows refusals before any lazy
   * namespace has loaded. The detail's own fields fill the key's variables.
   */
  words?: Readonly<Record<string, RefusalWording>>;
}
