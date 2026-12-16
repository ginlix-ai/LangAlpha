import { createContext, type RefObject } from 'react';
import type { ChatInputHandle } from '@/components/ui/chat-input';
import type { RequestKeyTracker } from '../../hooks/utils/requestKey';
import type { QueryClient } from '@tanstack/react-query';
import { queryKeys } from '@/lib/queryKeys';
import { sentMessageWords } from '../messageList/sentMessage';
import { randomUUID } from '@/lib/randomUUID';
import type { ChatMessagesOptions, useChatMessages } from '../../hooks/useChatMessages';
import type { ChatTabSpec } from './types';
import { opensTurn, type MessageLike } from '../messageList/messagePredicates';
import { assistantText, userMessageText } from '../messageList/messageText';
import type { SendOptions } from '../../session/types';
import { discardAttachment, freshenStaged, RESTAGE_AFTER_MS, withRestagedFiles } from '../../utils/attachmentUpload';
import { withGivenBack } from '@/components/ui/chat-input.helpers';
import type { AttachmentMeta } from '../../utils/fileUpload';

export const SideChatParent = createContext<{
  composer: RefObject<ChatInputHandle | null>;
  readShare: RequestKeyTracker['readShare'];
} | null>(null);

export type SideFileArtifact = (
  event: Parameters<NonNullable<ChatMessagesOptions['onFileArtifact']>>[0],
  profileWritten: RefObject<boolean>,
) => void;

interface Opening {
  parentId: string;
  workspaceId: string;
  message: string;
  additionalContext: Record<string, unknown>[] | null;
  attachmentMeta: AttachmentMeta[] | null;
  options: SendOptions;
  liveContext: string | null;
}

// One idle deadline per shared attempt, including auth before the first byte.
async function restage(first: Opening, workspaceId: string) {
  const controller = new AbortController();
  let timer: ReturnType<typeof setTimeout>;
  const onProgress = () => {
    clearTimeout(timer);
    timer = setTimeout(() => controller.abort(), 120_000);
  };
  onProgress();
  try {
    return await freshenStaged(first.additionalContext, first.attachmentMeta, workspaceId, {
      signal: controller.signal, onProgress,
    });
  } finally {
    clearTimeout(timer!);
  }
}

type Send = ReturnType<typeof useChatMessages>['handleSendMessage'];

/** Shared by every mount of one tab, including Back/Forward. A retried
 * opening keeps its request key until the server accepts the first turn. */
export class SideChatSession {
  readonly workspaceId: string;
  threadId?: string;
  deleted = false;
  pendingStops = 0;
  private text?: string;
  private listeners = new Set<() => void>();
  private recovery?: string;

  private creation?: Promise<string>;
  private creationKey?: string;
  private opening?: Opening;
  private manualOpener?: 'draft' | 'retry' | 'bubble';
  private openingReader?: symbol;
  private pendingSend?: symbol;
  private requestKey?: string;
  private followUp?: string;
  private attempt = 0;
  private staging?: ReturnType<typeof freshenStaged>;
  upload: 'idle' | 'pending' | 'failed' = 'idle';
  readonly tuning: SendOptions;

  constructor(start: Opening | { threadId: string; workspaceId: string }) {
    this.workspaceId = start.workspaceId;
    if ('threadId' in start) {
      this.threadId = start.threadId;
      this.creation = Promise.resolve(start.threadId);
    } else {
      this.opening = { ...start };
    }
    const { model, reasoningEffort, fastMode } = this.opening?.options ?? {};
    this.tuning = { model, reasoningEffort, fastMode };
  }

  // A remount can recover an unacknowledged send, but text returned by
  // Stop belongs to the editable draft, never to that pending send.
  visibleDraft(hideRecovery: boolean) {
    return this.text ?? (hideRecovery ? '' : this.recovery ?? '');
  }
  get draft() { return this.visibleDraft(false); }
  get awaitingAdmission() { return !!this.pendingSend; }
  get openingFiles() { return this.opening?.attachmentMeta; }

  removeOpeningFile(index: number) {
    const first = this.opening;
    if (!first?.attachmentMeta?.[index] || this.upload === 'pending') return;
    // Staged context entries and file metadata have the same order.
    const contexts = first.additionalContext ?? [];
    const file = contexts.filter((c) => typeof c.attachment_id === 'string')[index];
    if (!file || typeof file.attachment_id !== 'string') return;
    first.additionalContext = contexts.filter((c) => c !== file);
    first.attachmentMeta = first.attachmentMeta.filter((_, i) => i !== index);
    this.requestKey = undefined;
    // If an upload failed while another draft was being typed, keep the
    // original question behind its explicit Retry even after file removal.
    if (!this.initialMessage) this.upload = 'idle';
    discardAttachment(file.attachment_id);
    this.notify();
  }

  get hasDraft() {
    return !!(this.text || this.recovery || this.opening?.message || this.opening?.attachmentMeta?.length || this.opening?.additionalContext?.length);
  }

  subscribe = (listener: () => void) => {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  };

  saveDraft(text: string, recoveryHidden = false) {
    // Only editing the recovery copy replaces it. Returned steering has
    // its own draft, even when the user deletes every character.
    if (!this.pendingSend && !recoveryHidden && this.text === undefined) this.recovery = undefined;
    this.text = text;
    this.notify();
  }

  returnSteering(text: string) {
    this.text = withGivenBack(this.text ?? '', text);
    this.notify();
  }

  private notify() {
    for (const listener of this.listeners) listener();
  }

  get initialMessage() { return this.manualOpener ? '' : this.opening?.message ?? ''; }
  get retryMessage() {
    return this.manualOpener === 'retry' || (!this.manualOpener && this.upload === 'failed') ? this.opening?.message ?? '' : '';
  }

  // A late acknowledgement can reach the previous reader after Stop.
  // Only the reader that got the stream already has the first turn.
  modeFor(reader: symbol) { return reader === this.openingReader ? 'new' : this.mode; }
  get mode(): 'new' | 'resume' { return this.opening ? 'new' : 'resume'; }

  open(create: (parent: string, creationKey: string) => Promise<string>): Promise<string> {
    if (this.creation) return this.creation;
    if (!this.opening) throw new Error('Missing side chat origin');
    this.creation = create(this.opening.parentId, this.creationKey ??= randomUUID()).then((id) => {
      this.threadId = id;
      return id;
    }, (error) => {
      this.creation = undefined;
      throw error;
    });
    return this.creation;
  }

  /** A mount can disappear while the fork is being created. Only the
   * attached reader may dispatch its pending question. */
  attach(send: Send) {
    let attached = true;
    void this.creation?.then(() => {
      if (!attached) return;
      if (this.manualOpener === 'bubble') this.restoreOpening();
      else if (this.upload !== 'failed' && this.initialMessage.trim()) void this.send(send, this.initialMessage, () => attached);
    });
    return () => { attached = false; };
  }

  async send(send: Send, message: string, attached = () => true, retry = false) {
    // The request outlives its pane. A reopened pane may edit the next
    // draft but cannot replace the recovery copy until admission settles.
    if (this.pendingSend) return;
    const first = this.opening;
    if (!first) {
      // Reopening restores an unacknowledged follow-up for manual resend.
      // Reuse its key in case the server accepted it before disconnection.
      if (this.followUp !== message) this.requestKey = randomUUID();
      this.followUp = message;
      this.text = undefined;
      this.recovery = message;
      return this.dispatch(send, message);
    }
    if (this.manualOpener || first.message !== message) {
      // Stop suppresses automatic dispatch, but an unchanged manual
      // resend still belongs to the original request.
      if (first.message !== message) this.requestKey = undefined;
      this.manualOpener = undefined;
      first.message = message;
      if (retry) this.notify();
      else this.saveDraft('');
    }
    const key = this.requestKey ??= randomUUID();
    if (first.attachmentMeta?.some((m) => m.file && m.readyAt !== undefined && Date.now() - m.readyAt >= RESTAGE_AFTER_MS)) {
      // Reopening during an upload shares its result. Only the attached pane
      // can dispatch the opener, and retries keep the replacement ids.
      const attempt = ++this.attempt;
      this.upload = 'pending';
      this.notify();
      this.staging ??= restage(first, this.workspaceId);
      const parts = await this.staging;
      if (attempt !== this.attempt) return;
      this.staging = undefined;
      if (this.opening !== first || this.requestKey !== key) return;
      this.upload = parts ? 'idle' : 'failed';
      this.notify();
      if (!parts) {
        // No send started, so there is no failed bubble to retry. Leave
        // the opener beside any newer draft until an explicit retry.
        if (!this.text) this.refused(key);
        return;
      }
      first.additionalContext = parts.contexts;
      first.attachmentMeta = parts.meta;
      first.options = withRestagedFiles(first.options, parts);
      if (!attached()) return;
    }
    const context = first.liveContext
      ? [...(first.additionalContext ?? []), { type: 'directive', content: first.liveContext }]
      : first.additionalContext;
    return this.dispatch(send, message, first, context, attached);
  }

  private async dispatch(send: Send, message: string, first?: Opening,
    context: Opening['additionalContext'] = null, attached = () => true) {
    const attempt = Symbol();
    this.pendingSend = attempt;
    this.notify();
    try {
      return await send(message, context, first?.attachmentMeta ?? null, first?.options ?? this.tuning, { requestKey: this.requestKey });
    } finally {
      if (this.pendingSend === attempt) {
        this.pendingSend = undefined;
        // The failed bubble owns Retry only until its reader goes away.
        if (first) this.manualOpener = 'bubble';
        if (first && !attached()) this.restoreOpening();
        else this.notify();
      }
    }
  }

  private restoreOpening() {
    this.manualOpener = this.text ? 'retry' : 'draft';
    if (!this.text) {
      // Stop may race acceptance. Editing this copy releases it from the request.
      this.text = undefined;
      this.recovery = this.opening?.message;
    }
    this.notify();
  }

  /** A refused opener waits for the user, even across a remount. Never
   * return an old request over a question typed while it was in flight. */
  refused(key: string) {
    if (key !== this.requestKey) return false;
    if (this.opening) {
      if (!this.initialMessage && this.manualOpener !== 'bubble') return false;
      this.pendingSend = undefined;
      this.restoreOpening();
      return true;
    }
    this.pendingSend = undefined;
    if (this.recovery === undefined) return false;
    this.text = withGivenBack(this.text ?? '', this.recovery);
    this.recovery = undefined;
    this.notify();
    return true;
  }

  stopOpening() {
    if (this.opening && this.requestKey) this.refused(this.requestKey);
  }

  accepted(key: string, reader?: symbol) {
    if (key !== this.requestKey) return;
    this.pendingSend = undefined;
    if (this.opening) this.openingReader = reader;
    this.upload = 'idle';
    this.opening = undefined;
    this.manualOpener = undefined;
    this.recovery = undefined;
    this.followUp = undefined;
    this.requestKey = undefined;
    this.notify();
  }
}

/** Unsent work belongs to the parent, even when its panel unmounts. Keep
 * the original creation promise, attachments and request key in memory only. */
export type SideDraft = ChatTabSpec & { sideChat: SideChatSession };

export function rememberSideDraft(client: QueryClient, parent: string, tab: SideDraft) {
  client.setQueryData<SideDraft[]>(queryKeys.threads.sideDrafts(parent), (previous = []) => {
    const side = tab.sideChat;
    // Stop can return text after the pane closes. Keep the same session
    // reachable by the next reader even if the composer was empty.
    const keep = !side.deleted && (side.hasDraft || side.pendingStops > 0);
    if (previous.some((item) => item.sideChat === side) === keep) return previous;
    return keep ? [tab, ...previous] : previous.filter((item) => item.sideChat !== side);
  });
}

export function createSideChat(opening: Opening, fallbackTitle: string): SideDraft {
  return {
    chatId: `side:${randomUUID()}`,
    title: sentMessageWords(opening.message).slice(0, 48) || fallbackTitle,
    sideChat: new SideChatSession(opening),
  };
}

interface ContextMessage extends MessageLike {
  content?: unknown;
  contentSegments?: unknown;
  queued?: unknown;
  unadmitted?: unknown;
  isPending?: unknown;
}

function inConversation(m: ContextMessage) {
  return !m.queued && !m.unadmitted && !m.isPending && !m.queueError;
}

/** Text still streaming to the parent can be ahead of its saved step. */
export function liveSideContext(messages: readonly ContextMessage[]) {
  const at = messages.findLastIndex((m) => opensTurn(m) && inConversation(m));
  if (at < 0) return null;
  const question = userMessageText(messages[at]).slice(-4000);
  const reply = messages.slice(at + 1).filter((m) => m.role === 'assistant' && inConversation(m)).map((m) => assistantText(m)).join('\n').slice(-8000);
  if (!question && !reply) return null;
  return 'Quoted main conversation at fork time, for context only. '
    + JSON.stringify({ question, partialReply: reply }).replaceAll('<', '\\u003c');
}
