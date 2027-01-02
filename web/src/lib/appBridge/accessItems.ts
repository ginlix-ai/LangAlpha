import { ASK_FIRST, isPaidLeave, isPaidLimit, isToolScope, paidLimit, type Scope } from './protocol';
import { toolGrant, type ToolVerdicts } from './pageTools';

/** One thing the user allows or takes back: a scope, everything a page reads of one connector, one tool by name, or all its paid data, which shares one daily limit. */
export type AccessItem =
  | { kind: 'scope'; id: string; grants: string[]; scope: Scope }
  | { kind: 'connector'; id: string; grants: string[]; label: string }
  | { kind: 'tool'; id: string; grants: string[]; label: string; tool: string }
  | { kind: 'paid'; id: 'paid'; grants: string[]; labels: string[] };

/**
 * What a page asked for that is the user's to allow, as they are asked for it.
 * A connector's reads are one thing to them however many tools the page names;
 * a tool nothing says only reads stands alone. One the server refuses, or has
 * not answered for, is not theirs to allow.
 */
export function accessItems(asked: readonly Scope[], verdicts: ToolVerdicts): AccessItem[] {
  const scopes: AccessItem[] = [];
  const connectors = new Map<string, AccessItem & { kind: 'connector' }>();
  const named: AccessItem[] = [];
  const paid: AccessItem & { kind: 'paid' } = { kind: 'paid', id: 'paid', grants: [], labels: [] };
  for (const scope of asked) {
    if (!isToolScope(scope)) {
      if (ASK_FIRST.has(scope)) scopes.push({ kind: 'scope', id: scope, grants: [scope], scope });
      continue;
    }
    const verdict = verdicts.get(scope);
    if (!verdict || verdict.access === 'refused' || verdict.access === 'open') continue;
    const grant = toolGrant(verdict);
    if (verdict.access === 'paid') {
      paid.grants.push(grant);
      if (!paid.labels.includes(verdict.label)) paid.labels.push(verdict.label);
      continue;
    }
    if (verdict.access === 'ask') {
      named.push({ kind: 'tool', id: grant, grants: [grant], label: verdict.label, tool: verdict.name });
      continue;
    }
    const id = `mcp:${verdict.server}@${verdict.connector ?? ''}`;
    const held = connectors.get(id);
    if (held) held.grants.push(grant);
    else connectors.set(id, { kind: 'connector', id, grants: [grant], label: verdict.label });
  }
  return [...scopes, ...connectors.values(), ...named, ...(paid.grants.length ? [paid] : [])];
}

/** All of it is allowed, so there is nothing left to ask. */
export const itemGranted = (item: AccessItem, granted: ReadonlySet<string>): boolean =>
  item.grants.every((g) => granted.has(g)) && (item.kind !== 'paid' || paidLimit(granted) !== null);

/**
 * Whether turning `item` off takes back a grant: with what the page names now,
 * what was allowed when it named something else, so an older version brought
 * back asks again.
 */
export function itemCovers(item: AccessItem, grant: string): boolean {
  if (item.kind === 'paid') return isPaidLeave(grant);
  if (item.kind !== 'connector') return item.grants.includes(grant);
  const [server, connector] = item.id.split('@');
  return grant.startsWith(`${server}/`) && grant.endsWith(`@${connector}`);
}

/**
 * Some of it is allowed, which is what its switch shows: a page that came to
 * name another tool still reads, and spends on, what was allowed before.
 */
export const itemOn = (item: AccessItem, granted: ReadonlySet<string>): boolean =>
  [...granted].some((g) => !isPaidLimit(g) && itemCovers(item, g)) && (item.kind !== 'paid' || paidLimit(granted) !== null);
