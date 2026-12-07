import { mergeFields } from '@/packs/merge';
import type { SendContextSink } from '@/packs/slots/chatView';
import type { PackRequestContext } from '@/packs/wire';

/** What the chat asks at each send for the request context the packs add. */
export interface SendContext {
  /** The sink one pack's provider registers with, which says whose each reader is. */
  sinkFor(pack: string): SendContextSink;
  /** Every reader's fields in one context; a field two packs both set is refused (`mergeFields`). */
  collect(): PackRequestContext;
}

/** One per chat view: what its packs' surfaces register reaches this thread's sends and no other's. */
export function createSendContext(): SendContext {
  const readers = new Map<() => PackRequestContext, string>();
  const sinks = new Map<string, SendContextSink>();
  return {
    sinkFor(pack) {
      let sink = sinks.get(pack);
      if (!sink) {
        sink = {
          register(read) {
            readers.set(read, pack);
            return () => { readers.delete(read); };
          },
        };
        sinks.set(pack, sink);
      }
      return sink;
    },
    collect() {
      return mergeFields<PackRequestContext>('send context', [...readers].map(([read, pack]) => [pack, read()] as const));
    },
  };
}
