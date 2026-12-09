import { createElement, useMemo, type ReactElement } from 'react';
import type { OfferedPacks } from '@/packs/offered';
import { methodEntry } from './methods';

/** One subscription a frame holds: the stream it named and its arguments, checked. */
export interface HeldStream {
  method: string;
  args: unknown;
}

interface StreamPumpProps {
  /** The frame's subscriptions by id. */
  subs: ReadonlyMap<string, HeldStream>;
  /** The packs the bridge offers, so a stream of one the server stopped running has no pump. */
  offered: OfferedPacks;
  onEvent: (id: string, data: unknown) => void;
}

/**
 * The frame's streams, mounted only while it holds one: each stream method's
 * own pump, given the subscriptions that name it, sends their events. A pump
 * keeps its place while its subscriptions change, so a new one joins what is
 * already flowing.
 */
export function StreamPump({ subs, offered, onEvent }: StreamPumpProps): ReactElement {
  const byMethod = useMemo(() => {
    const out = new Map<string, Map<string, unknown>>();
    for (const [id, { method, args }] of subs) {
      let mine = out.get(method);
      if (!mine) out.set(method, (mine = new Map()));
      mine.set(id, args);
    }
    return out;
  }, [subs]);

  return (
    <>
      {[...byMethod].map(([method, held]) => {
        const entry = methodEntry(method, offered);
        return entry?.kind === 'stream' ? createElement(entry.Pump, { key: method, subs: held, onEvent }) : null;
      })}
    </>
  );
}
