/**
 * The messages queued to be turns of their own once the running one ends, as
 * the tray above the composer lists them. The server holds the queue and each
 * load reads it; a message this tab sent is listed from the moment it goes
 * out. One leaves for the transcript as the turn it opens is drawn there.
 */
import type { ArtifactCommentsShown } from '@/types/api';
import type { MessageSender } from '@/types/chat';
import type { WidgetContextSnapshot } from '@/lib/chatContext/contextSnapshot';
import { readArtifactCommentsShown } from '../components/artifactComments/artifactCommentSend';
import type { HeldSteer } from '../utils/cancelOutcome';
import { needsOwnTurn, type AttachmentMeta } from '../utils/fileUpload';
import { readSender } from './turnSender';
import type { SendOptions } from './types';

/** A send as it went out. Only the tab that sent it has this, and so its files. */
export interface QueuedSend {
  message: string;
  additionalContext: Record<string, unknown>[] | null;
  attachmentMeta: AttachmentMeta[] | null;
  modelOptions: SendOptions;
}

export interface QueuedTurn {
  requestKey: string;
  content: string;
  /** What it carries beside its words, by name: files, cards, commented files. */
  carries: string[];
  artifactComments?: ArtifactCommentsShown;
  widgetSnapshots?: WidgetContextSnapshot[];
  /** In a shared workspace, who queued it. */
  sender?: MessageSender;
  /** It carries what a running turn cannot take, so it cannot be sent now. */
  needsOwnTurn: boolean;
  /** The server could not open its turn. */
  refused?: boolean;
  /** When this view learned that the server holds it, or null while it is on
   *  its way: until then there is nothing to take back. */
  heldAt: number | null;
  sent?: QueuedSend;
}

const namesOf = (
  files: readonly { name: string }[] | null | undefined,
  cards: readonly WidgetContextSnapshot[] | undefined,
  shown: ArtifactCommentsShown | null | undefined,
): string[] => [...new Set([
  ...(files ?? []).map((f) => f.name),
  ...(cards ?? []).map((c) => c.label),
  ...(shown?.comments ?? []).map((c) => c.title ?? c.path),
])];

/** The row for a send going out now. */
export function queuedFromSend(requestKey: string, sent: QueuedSend): QueuedTurn {
  const { artifactComments, widgetSnapshots } = sent.modelOptions;
  return {
    requestKey,
    content: sent.message,
    carries: namesOf(sent.attachmentMeta, widgetSnapshots, artifactComments),
    ...(artifactComments ? { artifactComments } : {}),
    ...(widgetSnapshots?.length ? { widgetSnapshots } : {}),
    needsOwnTurn: needsOwnTurn(sent.additionalContext),
    heldAt: null,
    sent,
  };
}

function queuedFromServer(held: HeldSteer & { request_key: string }, readAt: number): QueuedTurn {
  const artifactComments = readArtifactCommentsShown(held.artifact_comments);
  const sender = readSender(held.sender);
  return {
    requestKey: held.request_key,
    content: held.content,
    carries: namesOf(held.files, held.widget_contexts, artifactComments),
    ...(artifactComments ? { artifactComments } : {}),
    ...(held.widget_contexts?.length ? { widgetSnapshots: held.widget_contexts } : {}),
    ...(sender ? { sender } : {}),
    needsOwnTurn: !!held.needs_own_turn,
    refused: !!held.refused,
    heldAt: readAt,
  };
}

/**
 * The queue after a read of the server's, asked for at `readAt`: what it
 * lists, in its order, then what this tab sent that the read was too early to
 * see. Anything else it leaves out has opened its turn or was taken back.
 */
export function syncQueuedTurns(prev: QueuedTurn[], listed: readonly HeldSteer[], readAt: number): QueuedTurn[] {
  const keyed = listed.filter((h): h is HeldSteer & { request_key: string } => !!h.next_turn && !!h.request_key);
  const own = new Map(prev.map((q) => [q.requestKey, q]));
  const keys = new Set(keyed.map((h) => h.request_key));
  const next = [
    ...keyed.map((h) => {
      const known = own.get(h.request_key);
      return known ? { ...known, refused: !!h.refused, heldAt: known.heldAt ?? readAt } : queuedFromServer(h, readAt);
    }),
    ...prev.filter((q) => !keys.has(q.requestKey) && (q.heldAt === null || q.heldAt > readAt)),
  ];
  return prev.length === 0 && next.length === 0 ? prev : next;
}
