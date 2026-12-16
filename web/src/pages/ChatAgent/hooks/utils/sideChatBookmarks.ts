import * as z from 'zod/mini';
import type { ComposerDraft } from '@/components/ui/chat-input.types';
import { sideChatBlocks } from '@/components/ui/chat-input.wire';
import type { HeldSteer } from '../../utils/cancelOutcome';
import { storageUser, userLocalStorage } from '@/lib/userStorage';

// A parent edit can remove the latest attachment while leaving an earlier
// one intact. Keep the accepted boundaries, never the attached text.
const receipt = z.object({
  resetPrefixes: z.optional(z.array(z.string())),
  slot: z.optional(z.number()), resetFrom: z.optional(z.nullable(z.string())),
  parentTurn: z.number(), steer: z.boolean(), turn: z.number(), after: z.string(),
  from: z.optional(z.nullable(z.string())), requestKey: z.optional(z.string()), reset: z.optional(z.boolean()),
});
// A parent cut invalidates only the removed suffix. A reset of the side
// transcript invalidates every receipt on its previous branch.
const cut = z.object({ branch: z.number(), turn: z.number(), keepQuestion: z.boolean() });
const history = z.record(z.string(), z.object({
  returned: z.optional(z.array(z.string())),
  resetBranch: z.optional(z.number()),
  resetKey: z.optional(z.string()),
  branch: z.number(), receipts: z.array(receipt), cuts: z.optional(z.array(cut)),
}));
type History = z.infer<typeof history>;
const key = (parent: string) => `side-chat:shares:${parent}`;

function read(parent: string): History {
  const stored = userLocalStorage.getItem(key(parent));
  if (!stored) return {};
  try {
    return history.safeParse(JSON.parse(stored)).data ?? {};
  } catch {
    return {};
  }
}

function save(parent: string, shares: History) {
  if (Object.keys(shares).length) userLocalStorage.setItem(key(parent), JSON.stringify(shares));
  else userLocalStorage.removeItem(key(parent));
}

// A parent has one storage record. Serialize the whole read/modify/write
// across tabs, including cuts and returns that touch several side chats.
// Queue reads behind prior writes, but never hold the lock over a fetch.
async function withShares<T>(parent: string, apply: (shares: History) => T, signal?: AbortSignal): Promise<T | undefined> {
  const user = storageUser();
  const run = () => {
    signal?.throwIfAborted();
    if (user !== storageUser()) return;
    return apply(read(parent));
  };
  if (typeof navigator === 'undefined' || !navigator.locks) return run();
  try {
    return await navigator.locks.request(key(parent), { signal }, run);
  } catch (error) {
    // Sandboxed pages can expose Web Locks but deny access.
    if (error instanceof DOMException && error.name === 'SecurityError') return run();
    throw error;
  }
}

// A later attachment covers only the turns after its starting digest. If
// a stop or edit removed that prefix, keep its suffix dormant until the
// missing turns are shared again. Validate every message on the chosen path.
function position(entry?: History[string], missing?: ReadonlySet<string>) {
  // Share the proof of each prefix. Copy just the selected path once,
  // even after hundreds of incremental attachments.
  type Proof = { length: number; key?: string; previous?: Proof };
  const root: Proof = { length: 0 };
  const paths = new Map<string, Proof>();
  let after: string | null = null;
  for (const r of entry?.receipts ?? []) {
    if (r.requestKey && missing?.has(r.requestKey)) continue;
    if (r.reset) {
      // A concurrent share can still extend a shorter, certified prefix
      // of this rewrite. Keep its proof, dropping unrelated branches.
      const compatible = new Set(r.resetPrefixes);
      for (const digest of paths.keys()) {
        if (!compatible.has(digest)) paths.delete(digest);
      }
      // The retained reset itself proves each shorter prefix, even
      // when the server returned the original shorter share unread.
      if (r.requestKey) {
        for (const digest of compatible) {
          if (!paths.has(digest)) paths.set(digest, { key: r.requestKey, length: 1 });
        }
      }
      after = null;
    }
    const prefix = r.from ? paths.get(r.from) : root;
    if (!prefix) continue;
    const keys = r.requestKey ? { key: r.requestKey, previous: prefix, length: prefix.length + 1 } : prefix;
    const known = paths.get(r.after);
    if (!known || keys.length < known.length) paths.set(r.after, keys);
    after = r.after;
  }
  const shareKeys: string[] = [];
  for (let path = after ? paths.get(after) : undefined; path?.key; path = path.previous) shareKeys.push(path.key);
  return { after, branch: entry?.branch ?? 0, shareKeys: shareKeys.reverse() };
}

export function sharedPosition(parent: string, side: string) {
  return position(read(parent)[side]);
}

export async function currentShare(
  parent: string, side: string, signal: AbortSignal, missing?: ReadonlySet<string>,
) {
  const current = await withShares(parent, (shares) => position(shares[side], missing), signal);
  if (!current) throw new DOMException('Account changed', 'AbortError');
  return current;
}

export const lastShared = (parent: string, side: string) => sharedPosition(parent, side).after;

export function forgetShared(parent: string, side: string) {
  void withShares(parent, (shares) => {
    delete shares[side];
    save(parent, shares);
  });
}

function survives(parentTurn: number, steer: boolean, { turn, keepQuestion }: Pick<z.infer<typeof cut>, 'turn' | 'keepQuestion'>) {
  return parentTurn < turn || (parentTurn === turn && keepQuestion && !steer);
}

// The admission turn alone cannot locate a steer. It may still be queued
// across an edit or have become a later question. Validate it on Add to chat.
export function rewindShared(parent: string, turn: number, keepQuestion: boolean) {
  void withShares(parent, (shares) => {
    const rewind = { turn, keepQuestion };
    for (const entry of Object.values(shares)) {
      entry.receipts = entry.receipts.filter((r) => (r.steer && r.requestKey) || survives(r.parentTurn, r.steer, rewind));
      // A tighter cut supersedes all looser cuts before it.
      const cuts = entry.cuts ??= [];
      entry.resetBranch ??= cuts[0]?.branch ?? entry.branch;
      while (cuts.length) {
        const last = cuts.at(-1)!;
        if (last.turn < turn || (last.turn === turn && !last.keepQuestion && keepQuestion)) break;
        cuts.pop();
      }
      // Each cut covers every send started up through this generation.
      cuts.push({ branch: entry.branch, ...rewind });
      entry.branch++;
    }
    if (Object.keys(shares).length) save(parent, shares);
  });
}

// A stop gives back the wire text. Rejoin its chip bodies with the local
// receipts before rolling them back, without persisting private quotes.
function returnedSideDraft(parent: string, shares: History, key: string, content: string): ComposerDraft | null {
  if (!content.includes('[Side chat · ')) return null;
  const blocks = sideChatBlocks(content);
  const mentions: ComposerDraft['mentions'] = [];
  let text = content;
  const matches = Object.entries(shares).flatMap(([sideId, entry]) =>
    entry.receipts.flatMap((r) => r.requestKey === key && r.steer && r.slot !== undefined
      ? [{ sideId, branch: entry.branch, r, slot: r.slot }] : []));
  for (const { sideId, branch, r, slot } of matches.sort((a, b) => a.slot - b.slot)) {
    const block = blocks.at(-slot);
    if (!block) continue;
    text = text.slice(0, block.index) + text.slice(block.end);
    mentions.unshift({
      kind: 'chip', source: 'side-chat', parentId: parent, sideId, branch,
      label: block.label, snippet: block.snippet, bookmark: r.after, throughTurn: r.turn,
      after: r.reset ? r.resetFrom ?? null : r.from ?? null, reset: r.reset, resetPrefixes: r.resetPrefixes,
    });
  }
  return mentions.length ? { text: text.trimEnd(), mentions, commands: [], files: [] } : null;
}

// Restore the draft from a snapshot before waiting for the cross-tab lock.
// A missing receipt still leaves the steer's complete wire text to restore.
export function returnedSideDrafts(
  parent: string, held: readonly HeldSteer[], queued?: ReadonlyMap<string, ComposerDraft>,
) {
  const shares = read(parent);
  const drafts = new Map<string, ComposerDraft>();
  for (const { request_key, content } of held) {
    if (!request_key) continue;
    const pending = queued?.get(request_key);
    // A queued reset may advance its generation before the rollback runs.
    // Identify that exact send without waiting for the lock to restore it.
    const draft = pending ? {
      ...pending,
      mentions: pending.mentions.map((m) => m.kind === 'chip' && m.source === 'side-chat' && m.reset
        ? { ...m, returnedKey: request_key } : m),
    } : returnedSideDraft(parent, shares, request_key, content);
    if (draft) drafts.set(request_key, draft);
  }
  return drafts;
}

// A stop in another tab can arrive before acceptance. Remember recent
// returns without changing edit boundaries. The server checks older keys.
export function undoReturnedShares(
  parent: string, returned: ReadonlySet<string>, { signal }: { signal?: AbortSignal } = {},
) {
  return withShares(parent, (shares) => {
    for (const entry of Object.values(shares)) {
      entry.receipts = entry.receipts.filter((r) => !r.requestKey || !returned.has(r.requestKey));
      entry.returned = [...new Set([...(entry.returned ?? []), ...returned])].slice(-64);
    }
    if (Object.keys(shares).length) save(parent, shares);
  }, signal);
}

// A longer prefix wins within a branch. After an edit, even a longer
// attachment from an older tab must leave the new branch's bookmark alone.
export function onSideChatAccepted(
  parent: string, draft?: ComposerDraft, parentTurn = 0, expectedSteer = false,
  queued?: Map<string, ComposerDraft>,
) {
  const updates = draft?.mentions?.flatMap((m) =>
    m.kind === 'chip' && m.source === 'side-chat' && m.parentId === parent ? [m] : []);
  if (!updates?.length) return undefined;
  // A rewind in another tab must see even the first pending share.
  const user = storageUser();
  const pending = new Map<string, number>();
  void withShares(parent, (shares) => {
    let changed = false;
    for (const { sideId } of updates) {
      if (!shares[sideId]) {
        shares[sideId] = { branch: 0, receipts: [] };
        changed = true;
      }
      pending.set(sideId, shares[sideId].branch);
    }
    if (changed) save(parent, shares);
  });
  const record = (admittedTurn: number, requestKey: string | undefined, steer: boolean) => withShares(parent, (shares) => {
    if (user !== storageUser()) return;
    for (const [i, { sideId, throughTurn, bookmark, after, branch = 0, reset, resetPrefixes, returnedKey }] of updates.entries()) {
      const entry = shares[sideId] ??= { branch: 0, receipts: [] };
      if (requestKey && entry.returned?.includes(requestKey)) continue;
      // The side transcript must still be the one selected. Parent edits
      // only cut sends already in flight, never a chip waiting in a draft.
      const sent = pending.get(sideId);
      if (sent === undefined) continue;
      // A prefix match says nothing about whether the parent kept the send.
      // Cuts persist across side rewrites so either callback order works.
      if (branch > sent || sent > entry.branch) continue;
      const boundary = entry.cuts?.find((c) => sent <= c.branch);
      if (boundary && !(steer && requestKey) && !survives(admittedTurn, steer, boundary)) continue;
      if (requestKey && entry.receipts.some((r) => r.requestKey === requestKey && r.after === bookmark)) continue;

      // A shorter share can outlive a longer one when the parent is edited.
      // Keep each branch ordered by its covered prefix, across tabs too.
      const earliest = entry.resetBranch ?? entry.cuts?.[0]?.branch ?? entry.branch;
      let at = entry.receipts.findLastIndex((r) => r.reset || r.turn <= throughTurn) + 1;
      const current = reset ? position(entry).after : null;
      // A parent cut can remove the receipt a full reset replaces.
      // It still starts at turn one, provided no side rewrite intervened.
      const restored = reset && returnedKey && returnedKey === entry.resetKey && entry.returned?.includes(returnedKey);
      const replacedByCut = reset && (branch >= earliest || restored)
        && entry.cuts?.some((c) => branch <= c.branch && c.branch < sent)
        && !entry.receipts.some((r) => r.after === after);
      if (reset && current !== after && !replacedByCut) {
        // Two tabs replaced the same obsolete digest. Either receipt can
        // prove that the other covers a prefix of the same rewrite.
        const latest = entry.receipts.findLast((r) => r.reset);
        if (!latest || latest.resetFrom !== after) continue;
        if (latest.resetPrefixes?.includes(bookmark)) {
          at = entry.receipts.findIndex((r) => r.resetFrom === after && r.resetPrefixes?.includes(bookmark));
        } else if (bookmark !== latest.after && !resetPrefixes?.includes(latest.after)) continue;
      } else {
        if (branch < earliest && !restored) continue;
        if (reset) {
          entry.resetBranch = ++entry.branch;
          entry.resetKey = requestKey;
          at = entry.receipts.length;
        }
      }
      entry.receipts.splice(at, 0, {
        resetPrefixes: reset ? resetPrefixes : undefined,
        slot: steer ? updates.length - i : undefined, resetFrom: reset ? after : undefined,
        parentTurn: admittedTurn, steer, turn: throughTurn, from: reset ? null : after, after: bookmark, requestKey, reset,
      });
    }
    save(parent, shares);
  });
  return (admittedTurn = parentTurn, requestKey?: string, steer = expectedSteer) => {
    // A successful write doesn't guarantee Stop can read it later.
    // Delivery or return releases this copy, independently of the lock.
    if (steer && requestKey && draft) queued?.set(requestKey, draft);
    void record(admittedTurn, requestKey, steer);
  };
}
