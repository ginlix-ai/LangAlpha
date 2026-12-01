import chatParts from 'virtual:packs/chat';
import { KeyOwners } from '@/packs/merge';
import type { WakeupRowFace, WakeupRowKind } from '@/packs/slots/chat';
import { BASE_OWNER } from '@/packs/types';
import type { WakeupArrival } from '@/types/chat';

/** The server's own kinds, which base names (`triggerText`). */
const BASE_KINDS = ['at', 'cron'] as const;

/** The packs' kinds by name; one base or another pack holds fails at load. */
function mergeKinds(): ReadonlyMap<string, WakeupRowKind> {
  const owners = new KeyOwners('wakeup kinds');
  for (const kind of BASE_KINDS) owners.claim(kind, BASE_OWNER);
  const kinds = new Map<string, WakeupRowKind>();
  for (const { pack, part } of chatParts) {
    for (const [kind, entry] of Object.entries(part.wakeups ?? {})) {
      owners.claim(kind, pack);
      kinds.set(kind, entry);
    }
  }
  return kinds;
}

const KINDS = mergeKinds();
const ROW_FACES: readonly WakeupRowFace[] = [...KINDS.values()].flatMap((entry) => entry.row ?? []);

/** Whether the server's own words name this kind. */
export function isBaseWakeupKind(kind: string): boolean {
  return (BASE_KINDS as readonly string[]).includes(kind);
}

/** A pack's kind of wakeup by its name; none for a base kind or one nothing in this build registers. */
export function packWakeupKind(kind: string): WakeupRowKind | undefined {
  return KINDS.get(kind);
}

/** The pack's row that draws this arrival as its own, if one claims it. */
export function wakeupRowFace(arrival: WakeupArrival): WakeupRowFace | undefined {
  return ROW_FACES.find((face) => face.claims(arrival));
}
