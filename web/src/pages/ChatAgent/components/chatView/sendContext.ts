import type { SendContextSink } from '@/packs/slots/chatView';
import type { PackRequestContext } from '@/packs/wire';

/** What the chat asks at each send for the request context the packs add. */
export interface SendContext extends SendContextSink {
  collect(): PackRequestContext;
}

/** One per chat view: what its packs' surfaces register reaches this thread's sends and no other's. */
export function createSendContext(): SendContext {
  const readers = new Set<() => PackRequestContext>();
  return {
    register(read) {
      readers.add(read);
      return () => { readers.delete(read); };
    },
    collect() {
      return Object.assign({}, ...[...readers].map((read) => read())) as PackRequestContext;
    },
  };
}
