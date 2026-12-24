// A script file, not a module, like shell.virtual.d.ts beside it.
declare module 'virtual:packs/bridgeProtocol' {
  import type { PackEntry } from '@/packs/types';
  import type { BridgeProtocolPart } from '@/packs/slots/bridgeProtocol';

  const parts: readonly PackEntry<BridgeProtocolPart>[];
  export default parts;
}
