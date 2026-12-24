// A script file, not a module, like shell.virtual.d.ts beside it.
declare module 'virtual:packs/brokerages' {
  import type { PackEntry } from '@/packs/types';
  import type { BrokeragesPart } from '@/packs/slots/brokerages';

  const parts: readonly PackEntry<BrokeragesPart>[];
  export default parts;
}
