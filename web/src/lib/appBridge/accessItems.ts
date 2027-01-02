import { ASK_FIRST, isToolScope, type Scope } from './protocol';
import { toolGrant, type ToolVerdicts } from './pageTools';

/** One thing the user allows or takes back: a scope, everything a page reads of one connector, or one tool by name. */
export type AccessItem =
  | { kind: 'scope'; id: string; grants: string[]; scope: Scope }
  | { kind: 'connector'; id: string; grants: string[]; label: string }
  | { kind: 'tool'; id: string; grants: string[]; label: string; tool: string };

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
  for (const scope of asked) {
    if (!isToolScope(scope)) {
      if (ASK_FIRST.has(scope)) scopes.push({ kind: 'scope', id: scope, grants: [scope], scope });
      continue;
    }
    const verdict = verdicts.get(scope);
    if (!verdict || verdict.access === 'refused' || verdict.access === 'open') continue;
    const grant = toolGrant(scope, verdict);
    if (verdict.access === 'ask') {
      named.push({ kind: 'tool', id: grant, grants: [grant], label: verdict.label, tool: verdict.tool });
      continue;
    }
    const id = `mcp:${verdict.server}@${verdict.connector ?? ''}`;
    const held = connectors.get(id);
    if (held) held.grants.push(grant);
    else connectors.set(id, { kind: 'connector', id, grants: [grant], label: verdict.label });
  }
  return [...scopes, ...connectors.values(), ...named];
}

export const itemGranted = (item: AccessItem, granted: ReadonlySet<string>): boolean => item.grants.every((g) => granted.has(g));
