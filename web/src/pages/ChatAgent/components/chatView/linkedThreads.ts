/**
 * The threads this one has exchanged messages with, read from the loaded
 * transcript the way the Analyst roster is: each `message_agent` slip it sent
 * and each message row it received. Pure, so the Status panel's Linked
 * section reads it once per transcript.
 */
import type { AgentMessageSenderKind, ThreadOrigin } from '@/types/api';
import type { ChatMessage } from '@/types/chat';
import type { TFn } from '@/lib/elapsed';
import { MESSAGE_AGENT_TOOL, readMessageCall } from '../agentMessages/messageCall';
import { agentMessageSender } from '../agentMessages/sender';

export interface LinkedThread {
  threadId: string;
  /** Its workspace, when a message from it said; the route looks it up otherwise. */
  workspaceId: string | null;
  /** Its title, as the server read it when this thread messaged it. */
  title: string | null;
  workspaceName: string | null;
  home: boolean;
  /** Who sent from there, as its last message received said. */
  senderKind: AgentMessageSenderKind | null;
  senderName: string | null;
  sent: number;
  received: number;
}

/** In the order each thread was first messaged or heard from. */
export function linkedThreadsOf(messages: readonly ChatMessage[]): LinkedThread[] {
  const byId = new Map<string, LinkedThread>();
  const entry = (threadId: string): LinkedThread => {
    let row = byId.get(threadId);
    if (!row) {
      row = {
        threadId, workspaceId: null, title: null, workspaceName: null, home: false,
        senderKind: null, senderName: null, sent: 0, received: 0,
      };
      byId.set(threadId, row);
    }
    return row;
  };
  for (const m of messages) {
    if (m.role === 'user') {
      const p = m.provenance;
      if (p?.kind !== 'agent_message' || !p.threadId) continue;
      const row = entry(p.threadId);
      row.received += 1;
      row.workspaceId = p.workspaceId ?? row.workspaceId;
      row.workspaceName = p.workspaceName ?? row.workspaceName;
      row.home ||= p.senderKind === 'home';
      row.senderKind = p.senderKind;
      row.senderName = p.senderName;
      continue;
    }
    if (m.role !== 'assistant') continue;
    for (const proc of Object.values(m.toolCallProcesses ?? {})) {
      if (proc.toolName !== MESSAGE_AGENT_TOOL) continue;
      const call = readMessageCall(proc);
      if (call.status !== 'sent' || !call.threadId) continue;
      const row = entry(call.threadId);
      row.sent += 1;
      row.title = call.title ?? row.title;
      row.workspaceName = call.workspaceName ?? row.workspaceName;
      row.home ||= call.home;
    }
  }
  return [...byId.values()];
}

/** Field for field, so the list keeps its identity while no message moves it. */
export function linkedThreadsEqual(a: readonly LinkedThread[], b: readonly LinkedThread[]): boolean {
  return a.length === b.length && a.every((row, i) => {
    const other = b[i];
    return (Object.keys(row) as (keyof LinkedThread)[]).every((key) => row[key] === other[key]);
  });
}

/** The linked threads less the Analysts this thread handed work to, whose
 *  rows in Working and Done already open them. */
export function withoutAnalysts(rows: LinkedThread[], analystIds: ReadonlySet<string>): LinkedThread[] {
  return analystIds.size === 0 ? rows : rows.filter((row) => !analystIds.has(row.threadId));
}

/**
 * One thing this thread is tied to, as the Status panel's Linked section and
 * the tray's Linked chip list it. The thread items carry the title known
 * without a read, which a row looks up itself when none is.
 */
export type LinkedItem =
  /** The thread that started this one; `exchange` holds the counts of any messages with it. */
  | {
      kind: 'startedBy'; threadId: string; title: string | null; chief: boolean; exchange: LinkedThread | null;
      /** The bot whose conversation started it, by name; absent for any other starter, a bot since deleted included. */
      bot?: string;
    }
  | { kind: 'startedByAutomation'; automationId: string; name: string | null }
  | { kind: 'messaged'; row: LinkedThread; title: string | null }
  /** An automation saved from this thread, which reports here. */
  | { kind: 'reports'; automationId: string; name: string };

export function linkedItemKey(item: LinkedItem): string {
  switch (item.kind) {
    case 'startedBy': return `started-${item.threadId}`;
    case 'startedByAutomation': return `started-${item.automationId}`;
    case 'messaged': return `messaged-${item.row.threadId}`;
    case 'reports': return `reports-${item.automationId}`;
  }
}

/**
 * The thread's links in the order the panel lists them: what started it, the
 * threads it messaged or heard from, then the automations saved from it. The
 * starter keeps the counts of any messages with it rather than being listed
 * twice, and an automation that started the thread is not listed again as
 * one that reports here.
 */
export function linkedItemsOf({ ownId, origin, linked, saved, bot }: {
  ownId: string | null;
  origin: ThreadOrigin | undefined;
  /** The name of the bot whose conversation `origin` names, where it is one. */
  bot?: string;
  linked: readonly LinkedThread[];
  saved: readonly { automation_id: string; name: string }[];
}): LinkedItem[] {
  const startedById = origin?.type === 'agent' && origin.id && origin.id !== ownId ? origin.id : null;
  const startedByAutomation = origin?.type === 'automation' && origin.id ? origin.id : null;
  const items: LinkedItem[] = [];
  if (startedById) {
    const exchange = linked.find((row) => row.threadId === startedById) ?? null;
    items.push({
      kind: 'startedBy', threadId: startedById, title: exchange?.title ?? null, chief: origin?.agent !== 'cli', exchange,
      ...(bot ? { bot } : {}),
    });
  } else if (startedByAutomation) {
    items.push({ kind: 'startedByAutomation', automationId: startedByAutomation, name: origin?.name ?? null });
  }
  for (const row of linked) {
    if (row.threadId !== startedById && row.threadId !== ownId) items.push({ kind: 'messaged', row, title: row.title });
  }
  for (const a of saved) {
    if (a.automation_id !== startedByAutomation) items.push({ kind: 'reports', automationId: a.automation_id, name: a.name });
  }
  return items;
}

/**
 * Who started the thread, by name: a bot by its own (it hands work off as a
 * Chief of Staff does, so the origin says `chief_of_staff`), else the Chief of
 * Staff; null for another thread's agent through the CLI.
 */
export function starterName(item: Extract<LinkedItem, { kind: 'startedBy' }>, t: TFn): string | null {
  return item.bot ?? (item.chief ? t('agents.chiefOfStaff') : null);
}

/** The title a link goes by when no read named it: who sent from there, or "a conversation". */
export function linkedThreadFallback(item: LinkedItem, t: TFn): string {
  if (item.kind === 'startedBy') return starterName(item, t) ?? t('chatView:chat.status.aConversation');
  if (item.kind !== 'messaged') return t('chatView:chat.status.aConversation');
  const { row } = item;
  const sender = row.senderKind
    ? agentMessageSender({ senderKind: row.senderKind, senderName: row.senderName, workspaceName: row.workspaceName }, t)
    : null;
  return sender ?? t('chatView:chat.status.aConversation');
}
