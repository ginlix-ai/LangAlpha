import wakeupParts from 'virtual:packs/wakeups';
import { KeyOwners } from '@/packs/merge';
import type { LegacyTargetReader, WakeupKindEntry } from '@/packs/slots/wakeups';
import { BASE_OWNER } from '@/packs/types';
import type { PackWakeupFields } from '@/packs/wire';
import type { BaseWakeupKind } from '@/types/wakeups';

/** The server's own kinds, which base words itself (`triggerText`). */
export const BASE_WAKEUP_KINDS: readonly BaseWakeupKind[] = ['at', 'cron'];

/** The packs' kinds by name; one base or another pack holds fails at load. */
function mergeKinds(): ReadonlyMap<string, WakeupKindEntry> {
  const owners = new KeyOwners('wakeup kinds');
  for (const kind of BASE_WAKEUP_KINDS) owners.claim(kind, BASE_OWNER);
  const kinds = new Map<string, WakeupKindEntry>();
  for (const { pack, part } of wakeupParts) {
    for (const [kind, entry] of Object.entries(part.kinds ?? {})) {
      owners.claim(kind, pack);
      kinds.set(kind, entry);
    }
  }
  return kinds;
}

function mergeLegacyTargets(): LegacyTargetReader | null {
  const owners = new KeyOwners('wakeup targets');
  let reader: LegacyTargetReader | null = null;
  for (const { pack, part } of wakeupParts) {
    if (!part.legacyTarget) continue;
    owners.claim('market_target', pack);
    reader = part.legacyTarget;
  }
  return reader;
}

const KINDS = mergeKinds();
const NOTICE_READERS = wakeupParts.map(({ part }) => part).filter((part) => part.noticeFields);
const LEGACY_TARGET = mergeLegacyTargets();

/** Whether the server's own words name this kind. */
export function isBaseWakeupKind(kind: string): kind is BaseWakeupKind {
  return (BASE_WAKEUP_KINDS as readonly string[]).includes(kind);
}

/** A pack's kind of wakeup by its name; none for a base kind or one nothing in this build registers. */
export function wakeupKind(kind: string): WakeupKindEntry | undefined {
  return KINDS.get(kind);
}

/** What the packs add to a wake notice, read off its untrusted form. */
export function packNoticeFields(raw: Readonly<Record<string, unknown>>): PackWakeupFields {
  const fields: PackWakeupFields = {};
  for (const part of NOTICE_READERS) Object.assign(fields, part.noticeFields?.(raw));
  return fields;
}

/** The pack that reads a target set before wakeups, or null when none in this build does. */
export function legacyTargetReader(): LegacyTargetReader | null {
  return LEGACY_TARGET;
}
