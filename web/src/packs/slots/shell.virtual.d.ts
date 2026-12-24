// A script file, not a module: `declare module` for a name nothing resolves
// is only allowed here, and every tsconfig project that reads `src` sees it.
declare module 'virtual:packs/shell' {
  import type { PackEntry } from '@/packs/types';
  import type { AllPackGates, ShellPart } from '@/packs/slots/shell';

  const parts: readonly PackEntry<ShellPart>[];
  export default parts;
  /** Generated: each pack's `useGates`, one call apiece. A test that mocks this module provides it too. */
  export function usePackGates(): AllPackGates;
}
