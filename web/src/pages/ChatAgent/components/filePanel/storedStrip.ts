/**
 * The tab strip as it is stored: which tabs outlive a reload, and how a
 * strip is written to and read back from its key.
 */
import * as z from 'zod/mini';
import { userLocalStorage } from '@/lib/userStorage';
import { freshStrips } from './freshStrips';
import { packTabKind } from '@/lib/packTabs';
import { PREVIEW_PORT_MAX, PREVIEW_PORT_MIN } from './types';
import type { FileTab, StripBody, TabBody, TabsState } from './useFileTabs';

/** The kinds that live only as long as the transcript, or the watch, they point into. */
const EPHEMERAL_KINDS = ['tool', 'sources', 'chat', 'status', 'post', 'postFile'] as const satisfies readonly FileTab['kind'][];
type EphemeralKind = (typeof EPHEMERAL_KINDS)[number];
type PersistableTab = Exclude<FileTab, { kind: 'empty' | EphemeralKind }>;

function isPersistable(tab: FileTab): tab is PersistableTab {
  if (tab.kind === 'pack') {
    const kind = packTabKind(tab.packKind);
    return !!kind && !kind.ephemeral;
  }
  return tab.kind !== 'empty' && !(EPHEMERAL_KINDS as readonly string[]).includes(tab.kind);
}

// The stored strip is names only: a file tab is its path, a preview tab its
// port (the signed URL it runs on is short-lived and never stored), a pack's
// tab what its kind stores. Unknown keys are dropped, so entries written before
// a field existed still load. A kind with no schema here (tool, sources,
// status) and none a pack registers is never written and, should one turn up,
// dropped on read: its body is a transcript record that a reload replays under
// a new identity, a watch that has ended, or a kind this build does not carry.
// One schema per kind, looked up by the entry's own `kind`, rather than a
// discriminated union: the union is the one zod feature nothing on the first
// load uses, and pulling it in charges the entry chunk for a lazy panel.
const persistedTabSchemas = {
  file: z.object({
    kind: z.literal('file'),
    path: z.string().check(z.minLength(1)),
    preview: z.catch(z.boolean(), false),
  }),
  memory: z.object({ kind: z.literal('memory') }),
  browser: z.object({ kind: z.literal('browser') }),
  drive: z.object({
    kind: z.literal('drive'),
    loc: z.catch(z.object({
      space: z.catch(z.optional(z.nullable(z.string())), undefined),
      file: z.catch(z.optional(z.nullable(z.string())), undefined),
      dir: z.catch(z.optional(z.nullable(z.string())), undefined),
      memos: z.catch(z.optional(z.boolean()), undefined),
      shared: z.catch(z.optional(z.boolean()), undefined),
      link: z.catch(z.optional(z.nullable(z.string())), undefined),
      trash: z.catch(z.optional(z.boolean()), undefined),
      pane: z.catch(z.optional(z.boolean()), undefined),
    }), {}),
    entryId: z.catch(z.optional(z.string()), undefined),
    preview: z.catch(z.boolean(), false),
  }),
  preview: z.object({
    kind: z.literal('preview'),
    // Outside the served range the tab would restore as a permanent error
    // card rather than an app, so it is dropped with the entry.
    port: z.int().check(z.gte(PREVIEW_PORT_MIN), z.lte(PREVIEW_PORT_MAX)),
    title: z.optional(z.string()),
    previewPath: z.optional(z.string()),
    command: z.optional(z.string()),
  }),
};
type PersistedTabKind = keyof typeof persistedTabSchemas;
type PersistedTab = { [K in PersistedTabKind]: z.infer<(typeof persistedTabSchemas)[K]> }[PersistedTabKind];
type StoredPackTab = Extract<TabBody, { kind: 'pack' }>;

function parsePersistedTab(entry: unknown): PersistedTab | StoredPackTab | null {
  const kind = typeof entry === 'object' && entry !== null ? (entry as { kind?: unknown }).kind : undefined;
  if (typeof kind !== 'string') return null;
  if (Object.hasOwn(persistedTabSchemas, kind)) {
    const parsed = persistedTabSchemas[kind as PersistedTabKind].safeParse(entry);
    return parsed.success ? parsed.data : null;
  }
  const pack = packTabKind(kind);
  if (!pack || pack.ephemeral) return null;
  const spec = pack.parse(entry as Readonly<Record<string, unknown>>);
  return spec ? { kind: 'pack', packKind: kind, spec } : null;
}

/** More tabs than fit any strip is a corrupt or hostile store; the excess is dropped, not fatal. */
const MAX_PERSISTED_TABS = 64;

const persistedStateSchema = z.object({
  tabs: z.pipe(z.array(z.unknown()), z.transform((tabs) => tabs.slice(0, MAX_PERSISTED_TABS))),
  // -1 is the empty tab, which is not stored as an entry.
  active: z.catch(z.int(), 0),
});

let nextId = 0;
export const newId = () => `t${++nextId}`;

export function emptyTab(): FileTab {
  return { id: newId(), kind: 'empty' };
}

export function blankStrip(): StripBody {
  const tab = emptyTab();
  return { tabs: [tab], activeId: tab.id };
}

/** Strips written before tabs carried a `kind` held files only. */
function withKind(raw: unknown): unknown {
  return raw && typeof raw === 'object' && !('kind' in raw) ? { ...raw, kind: 'file' } : raw;
}

function revive(t: PersistedTab | StoredPackTab): FileTab {
  return t.kind === 'file' ? { id: newId(), ...t, location: null, locationSeq: 0 } : { id: newId(), ...t };
}

function toPersisted({ id: _id, ...body }: PersistableTab): PersistedTab | Record<string, unknown> {
  if (body.kind === 'pack') return { kind: body.packKind, ...packTabKind(body.packKind)?.store(body.spec) };
  if (body.kind === 'drive') {
    const { tab: _tab, version: _version, against: _against, ask: _ask, section: _section, memoList: _memoList, ...place } = body.loc;
    return { ...body, loc: place };
  }
  if (body.kind !== 'file') return body;
  const { location: _location, locationSeq: _seq, ...file } = body;
  return file;
}

function serialize({ tabs, activeId }: StripBody): string {
  const named = tabs.filter(isPersistable);
  // -1 when the empty tab is active, so the strip comes back parked on it.
  // A tab that is not stored comes back on the stored one before it, else
  // the first, else parked: what it showed is gone with the transcript.
  let active = named.findIndex((t) => t.id === activeId);
  if (active < 0 && named.length && !tabs.some((t) => t.id === activeId && t.kind === 'empty')) {
    const at = tabs.findIndex((t) => t.id === activeId);
    active = Math.max(0, named.filter((t) => tabs.indexOf(t) < at).length - 1);
  }
  return JSON.stringify({ tabs: named.map(toPersisted), active });
}

/**
 * Save a strip. One handed on from a chat's held strip leaves that copy in
 * place, kept current, until its own reads back from storage, which refuses
 * quietly: a reopen then still finds the latest strip.
 */
export function saveStrip(store: string, strip: TabsState, fresh: boolean): void {
  const json = serialize(strip);
  const saved = writeStrip(store, json, fresh);
  if (!strip.handedFrom) return;
  // Once saved, the thread's copy is the strip, and a later refusal leaves it
  // as any thread's is left.
  if (saved) freshStrips.delete(strip.handedFrom);
  else if (freshStrips.has(strip.handedFrom)) freshStrips.set(strip.handedFrom, json);
}

/** Whether the strip is now there to read back. */
function writeStrip(store: string, json: string, fresh: boolean): boolean {
  if (fresh) {
    freshStrips.set(store, json);
    return true;
  }
  try {
    userLocalStorage.setItem(store, json);
    return userLocalStorage.getItem(store) === json;
  } catch { /* a full or blocked store is not worth failing a render over */ }
  return false;
}

/**
 * The strip a key holds, or null when it holds nothing readable. A key that
 * parses to no tabs is a strip the reader emptied on purpose, and comes back
 * as the empty tab rather than as "absent".
 */
export function readPersisted(key: string | null, fresh: boolean): StripBody | null {
  if (!key) return null;
  try {
    const raw = fresh ? freshStrips.get(key) : userLocalStorage.getItem(key);
    if (!raw) return null;
    const saved = persistedStateSchema.safeParse(JSON.parse(raw));
    if (!saved.success) return null;
    // `active` indexes the saved array, entries this build drops included, so
    // it is matched while walking that array: the saved tab if it survived,
    // else the nearest surviving one before it.
    const tabs: FileTab[] = [];
    let activeId: string | null = null;
    saved.data.tabs.forEach((entry, i) => {
      const tab = parsePersistedTab(withKind(entry));
      if (!tab) return;
      const revived = revive(tab);
      tabs.push(revived);
      if (i <= saved.data.active) activeId = revived.id;
    });
    if (!tabs.length) return blankStrip();
    if (saved.data.active < 0) {
      const empty = emptyTab();
      return { tabs: [...tabs, empty], activeId: empty.id };
    }
    return { tabs, activeId: activeId ?? tabs[0].id };
  } catch {
    return null;
  }
}
