// A script file, not a module, like shell.virtual.d.ts beside it.
declare module 'virtual:packs/locales' {
  import type { ResourceKey } from 'i18next';

  /** Each namespace the selected packs own, by locale, loaded on demand like a base one. */
  const namespaces: Readonly<Record<string, Readonly<Record<string, () => Promise<{ default: ResourceKey }>>>>>;
  export default namespaces;
}
