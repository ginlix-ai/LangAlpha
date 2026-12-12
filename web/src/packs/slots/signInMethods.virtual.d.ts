// A script file, not a module, like shell.virtual.d.ts beside it.
declare module 'virtual:packs/signInMethods' {
  import type { PackEntry } from '@/packs/types';
  import type { SignInMethodsPart } from '@/packs/slots/signInMethods';

  const parts: readonly PackEntry<SignInMethodsPart>[];
  export default parts;
}
