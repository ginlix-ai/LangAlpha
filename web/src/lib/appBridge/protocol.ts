/**
 * The messages between an app the user's agent built and the app's page
 * framing it. The app holds no credential: it asks, and this page reads what
 * it asks for as the signed-in user, inside the scopes the user granted. The
 * dashboard kit (`dashboard-page/references/kit.js`) is the app side.
 *
 * Every message carries `la: 1`. A change that breaks the app side takes a new
 * version, and this page keeps answering the old one: a kit is copied into the
 * app, so the copies in the wild are never updated.
 */
import packs from 'virtual:packs/bridgeProtocol';
import { KeyOwners, mergeSlot } from '@/packs/merge';
import { BASE_OWNER } from '@/packs/types';
import { BUILD_PACKS, ownerOffered, type OfferedPacks } from '@/packs/offered';
import type { PackBridgeScope } from '@/packs/slots/bridgeProtocol';

export const PROTOCOL_VERSION = 1;

/** What an app may read, by the name it declares: base's, or a selected pack's. */
export type Scope = string;

/**
 * Base's scopes. A pack adds its own (`bridgeProtocol`), placed among these.
 * The user's threads are their work, so the page asks the user first.
 */
const BASE_SCOPES: readonly Omit<PackBridgeScope, 'place'>[] = [
  { scope: 'threads', askFirst: true, labelKey: 'appBridge.scope.threads' },
];

/** A scope with the pack that adds it; base's own have none. */
type ScopeRow = Omit<PackBridgeScope, 'place'> & { pack?: string };

const SCOPE_TABLE = mergeSlot<ScopeRow>(
  'bridge scopes',
  BASE_SCOPES,
  packs.flatMap(({ pack, part }) => (part.scopes ?? []).map(({ place, ...entry }) => ({ pack, place, entry: { ...entry, pack } }))),
  (entry) => entry.scope,
);

/** Every scope this build has, in order. A page that declares another is answered as though it had not. */
export const SCOPES: readonly Scope[] = SCOPE_TABLE.map((entry) => entry.scope);
export const ASK_FIRST: ReadonlySet<Scope> = new Set(SCOPE_TABLE.filter((entry) => entry.askFirst).map((entry) => entry.scope));
const LABEL_KEYS: ReadonlyMap<Scope, string> = new Map(SCOPE_TABLE.map((entry) => [entry.scope, entry.labelKey]));

/** Its words in the consent bar; only a scope this build has is ever pending there. */
export const scopeLabelKey = (scope: Scope): string => LABEL_KEYS.get(scope) ?? scope;

/**
 * A tool of one of the user's connectors, declared beside the scopes as
 * `mcp:<server>/<tool>` in the server's own spelling (`pageTools.ts`). Which
 * ones exist is the user's, not the build's, so it is known by its shape.
 */
const TOOL_SCOPE = /^mcp:[\w.-]{1,128}\/[^\s,@!]{1,256}$/;
export const isToolScope = (s: unknown): s is Scope => typeof s === 'string' && TOOL_SCOPE.test(s);
/** A tool as the user's answer for it is kept (`toolGrant`): by its server's own name, which may hold what a scope cannot. */
const TOOL_GRANT = /^mcp:[\w.-]{1,128}\/.{1,256}@[\w-]+[!$]?$/s;
export const isToolGrant = (s: string): boolean => TOOL_GRANT.test(s);
/** Ends the grant of a tool the page may spend on. */
export const PAID_MARK = '$';
const isPaidGrant = (s: string): boolean => isToolGrant(s) && s.endsWith(PAID_MARK);
/** What lets a page spend: the tools, and the limit. */
export const isPaidLeave = (s: string): boolean => isPaidLimit(s) || isPaidGrant(s);
/** The most a page may spend on paid data in a day, in credits, as it is kept among its grants (`page_paid.py` reads it). */
const PAID_LIMIT = /^paid:([1-9]\d{0,5})$/;
/** The limit suggested when the page first asks. */
export const DEFAULT_PAID_LIMIT = 200;
export const paidLimitGrant = (credits: number): string => `paid:${credits}`;
export const isPaidLimit = (s: string): boolean => PAID_LIMIT.test(s);
export function paidLimit(granted: ReadonlySet<string>): number | null {
  for (const s of granted) {
    const held = PAID_LIMIT.exec(s);
    if (held) return Number(held[1]);
  }
  return null;
}
/** How many tools one page may declare, as the server takes them. */
const MAX_TOOL_SCOPES = 50;

export const isScope = (s: unknown): s is Scope => typeof s === 'string' && SCOPES.includes(s);

const SCOPE_OWNERS: ReadonlyMap<Scope, string | undefined> = new Map(SCOPE_TABLE.map((entry) => [entry.scope, entry.pack]));

/** The scopes of `asked` a page is offered: base's, and a pack's while the server runs it. */
export function offeredScopes(asked: readonly Scope[], offered: OfferedPacks): Scope[] {
  return asked.filter((scope) => ownerOffered(SCOPE_OWNERS.get(scope), offered));
}

/** Read in order after base's thread and workspace, so a target naming two kinds opens as it always has. */
const OPENS = (() => {
  const owners = new KeyOwners('bridge open targets');
  for (const kind of ['thread', 'workspace']) owners.claim(kind, BASE_OWNER);
  return packs.flatMap(({ pack, part }) => (part.opens ?? []).map((open) => {
    owners.claim(open.kind, pack);
    return { pack, open };
  }));
})();

export interface Theme {
  mode: 'light' | 'dark';
  /** CSS custom properties by name (`--color-text-primary`), resolved. */
  vars: Record<string, string>;
}

/** Where a page asked to send the user; a pack's target arrives as the path it names in the app. */
export type OpenTarget =
  | { thread: string; workspace?: string }
  | { workspace: string }
  | { kind: string; to: string };

/** `reauth`, `refused` and `tool` are a connector's: it must be signed in to again, the call is not one a page may make, the tool answered with an error. `limit` is paid data stopped by the page's daily limit or the user's credits. */
export type ErrorCode = 'scope' | 'rate' | 'bad_request' | 'unavailable' | 'failed' | 'reauth' | 'refused' | 'tool' | 'limit';

/**
 * App → page, as `parseAppMessage` reads it: every field checked. `doc` is the
 * id a kit picks once per document and puts on every message, so the page
 * answers only the document it welcomed; a kit from before it sends none.
 * `bye` is that document going away. A method name is checked against the
 * methods the page has (`methodEntry`), which this file does not hold.
 */
export type AppMessage = { doc: string | null } & (
  | { type: 'hello'; scopes: Scope[] }
  | { type: 'req' | 'sub'; id: string; method: string; params: Record<string, unknown> }
  | { type: 'unsub'; id: string }
  | { type: 'open'; target: OpenTarget }
  | { type: 'bye' }
);

type Fields = Record<string, unknown>;

const isFields = (v: unknown): v is Fields => typeof v === 'object' && v !== null;
const text = (v: unknown): string | null => (typeof v === 'string' && v ? v : null);

/** A call's id as the kit numbers it; the page echoes it back as a string. */
function callId(v: unknown): string | null {
  if (typeof v === 'number' && Number.isFinite(v)) return String(v);
  return text(v);
}

function openTarget(v: unknown, offered: OfferedPacks): OpenTarget | null {
  if (!isFields(v)) return null;
  const thread = text(v.thread);
  const workspace = text(v.workspace);
  if (thread) return workspace ? { thread, workspace } : { thread };
  if (workspace) return { workspace };
  for (const { pack, open } of OPENS) {
    if (!offered.has(pack)) continue;
    const to = open.path(v);
    if (to) return { kind: open.kind, to };
  }
  return null;
}

/**
 * A message from a frame, or null for anything that is not one this page
 * speaks: another protocol version, an unknown type, a call with no id. Scopes
 * the page does not know are dropped rather than refusing the hello, so a kit
 * newer than the page still gets what both know. A target only a pack not
 * offered reads is one the page does not know.
 */
export function parseAppMessage(data: unknown, offered: OfferedPacks = BUILD_PACKS): AppMessage | null {
  if (!isFields(data) || data.la !== PROTOCOL_VERSION) return null;
  const doc = text(data.doc)?.slice(0, 64) ?? null;
  switch (data.type) {
    case 'hello': {
      const asked: unknown[] = Array.isArray(data.scopes) ? [...new Set(data.scopes)] : [];
      return { doc, type: 'hello', scopes: [...asked.filter(isScope), ...asked.filter(isToolScope).slice(0, MAX_TOOL_SCOPES)] };
    }
    case 'req':
    case 'sub': {
      const id = callId(data.id);
      const method = text(data.method);
      if (!id || !method) return null;
      const params = isFields(data.params) && !Array.isArray(data.params) ? data.params : {};
      return { doc, type: data.type, id, method, params };
    }
    case 'unsub': {
      const id = callId(data.id);
      return id ? { doc, type: 'unsub', id } : null;
    }
    case 'open': {
      const target = openTarget(data.target, offered);
      return target ? { doc, type: 'open', target } : null;
    }
    case 'bye':
      return { doc, type: 'bye' };
    default:
      return null;
  }
}

/**
 * The kit's own words in the user's language, by dotted key (`ago.minutes`),
 * with `{{name}}` placeholders the kit fills in. A key it is not sent keeps
 * its English.
 */
export type KitStrings = Record<string, string>;

/** Page → app. `doc` echoes the welcomed document's, for a kit to drop what was meant for another. */
export type PageMessage = { la: 1; doc?: string } & (
  | { type: 'welcome'; scopes: Scope[]; pending: Scope[]; theme: Theme; locale: string; strings?: KitStrings }
  /** Everything granted now, whole: a scope no longer on it was taken away. */
  | { type: 'grant'; scopes: Scope[] }
  | { type: 'theme'; theme: Theme }
  | { type: 'locale'; locale: string; strings: KitStrings }
  | { type: 'res'; id: string; ok: true; data: unknown }
  | { type: 'res'; id: string; ok: false; error: { code: ErrorCode; message: string } }
  /** One of a stream's events, whole, as its method's pump sends it. */
  | { type: 'evt'; id: string; data: unknown }
);

/** `threads.recent`'s answer, one per thread. A pack's methods keep their shapes beside them. */
export interface ThreadItem { id: string; title: string; workspaceId: string; updatedAt: string | null }
