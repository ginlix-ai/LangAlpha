// A script file, not a module, like shell.virtual.d.ts beside it.
declare module 'virtual:packs/welcomeOffer' {
  import type { PackEntry } from '@/packs/types';
  import type { WelcomeOfferPart } from '@/packs/slots/welcomeOffer';

  const parts: readonly PackEntry<WelcomeOfferPart>[];
  export default parts;
}
