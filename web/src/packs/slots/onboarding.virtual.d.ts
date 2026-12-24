// A script file, not a module, like shell.virtual.d.ts beside it.
declare module 'virtual:packs/onboarding' {
  import type { PackEntry } from '@/packs/types';
  import type { OnboardingPart } from '@/packs/slots/onboarding';

  const parts: readonly PackEntry<OnboardingPart>[];
  export default parts;
}
