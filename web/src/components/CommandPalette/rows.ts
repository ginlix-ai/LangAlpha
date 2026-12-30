import {
  Archive,
  ArchiveRestore,
  Copy,
  ExternalLink,
  FileText,
  Link2,
  MessageSquare,
  MessageSquareQuote,
  PencilLine,
  Pin,
  PinOff,
  Sparkles,
} from 'lucide-react';
import type { LinkOpens } from '@/api/linkOpens';
import type { SharedFileRef } from '@/api/sharedWithMe';
import type { MatchRange, SearchFileHit, SearchThreadHit, SearchTurnHit } from '@/api/search';
import { sharedLinkPlace, type LinkWithin, type SharedLink, type SharedLinkPlace } from '@/lib/sharedLinks';
import type { SlashCommand } from '@/components/ui/chat-input.types';
import { answererName, conversationBotId } from '@/lib/bots';
import { writerName } from '@/lib/sharedThreads';
import { fileGlyph } from '@/pages/ChatAgent/components/filePanel/fileMeta';
import { sentMessageWords, threadName } from '@/pages/ChatAgent/components/messageList/sentMessage';
import { threadPath, workspaceFilePath } from '@/pages/ChatAgent/utils/chatRoutes';
import { foundPath, type Found } from '@/pages/ChatAgent/utils/findRoute';
import type { Thread } from '@/types/api';
import type { PaletteAction, PaletteItem, Place } from './types';

type T = (key: string, options?: Record<string, unknown>) => string;

/** How rows name workspaces, agents and times, as the rest of the app does. */
export interface Names {
  /** The workspace's name as the app shows it (Home is the Chief of Staff), else `given`. */
  workspaceName: (workspaceId: string, given?: string) => string;
  /** Whether the agent that answers in this workspace is the Chief of Staff. */
  isHome: (workspaceId: string) => boolean;
  when: (iso: string | null | undefined) => string;
  /** A bot's name, where the app already holds its bots; nothing is asked of the server for it. */
  botName?: (botId: string) => string | undefined;
}

/**
 * Where a row says a thread is. A bot's conversation lives in Home, but it is
 * the bot's and not the Chief of Staff's, so it says Bot, as a workspace's row
 * says Workspace, beside the bot's name in its lead.
 */
export function threadWhere(
  conversationOfBot: string | undefined,
  workspaceId: string,
  given: string | undefined,
  names: Names & { t: T },
): string {
  return conversationOfBot ? names.t('commandPalette:palette.kind.bot') : names.workspaceName(workspaceId, given);
}

/**
 * Where new work goes: the workspace on screen, else Home and its Chief of
 * Staff. `pending` while that is still being looked up; with Home unread for
 * good there is nowhere, so nothing offers to start a thread.
 */
export interface NewWork {
  workspaceId: string | undefined;
  pending: boolean;
  canStartThread: boolean;
  /** The agent new work goes to, as rows name it; unset while pending. */
  where: string | undefined;
}

/** What rows need from the app: its words, its names, and what a row does there. */
export interface Verbs extends Names {
  t: T;
  newWork: NewWork;
  /** A thread, in its workspace, with any words left unsent in its composer. */
  openThread: (threadId: string, workspaceId: string, also?: { draftMessage?: string }) => void;
  /** What a search found, where it was said. */
  openFound: (found: Found, workspaceId: string) => void;
  /** A new thread in the workspace (where new work goes when unset), its composer holding a draft. */
  newThread: (workspaceId: string | undefined, draft?: { message?: string; commands?: SlashCommand[] }) => void;
  openFile: (workspaceId: string, path: string) => void;
  /** Where a share link opens, beside the chat on screen where it can. */
  openPlace: (place: SharedLinkPlace, within: LinkWithin) => void;
  /** Asks where to save a copy of a file shared by link. */
  saveShared: (file: SharedFileRef) => void;
  /** An app path, as a link to it would open it. */
  go: (path: string) => void;
  copy: (text: string) => void;
  /** Opens an app path in a new tab, a page tab with tabs on; null where none can open (useOpenInNewTab). */
  openInNewTab: ((path: string) => void) | null;
  renameThread: (thread: ThreadRef, title: string) => void;
  pinThread: (thread: ThreadRef, pinned: boolean) => void;
  /**
   * At once, or once confirmed for a thread with a run going. Once the server
   * has archived the thread on screen, the next one in its workspace opens in
   * its place, as from the sidebar.
   */
  archiveThread: (thread: ThreadRef) => void;
  unarchiveThread: (thread: ThreadRef) => void;
}

type Actions = [PaletteAction, ...PaletteAction[]];

export function runs(id: string, label: string, icon: PaletteAction['icon'], run: () => void, pending = false): PaletteAction {
  return pending ? { id, label, icon, effect: 'run', run, pending } : { id, label, icon, effect: 'run', run };
}

export function inNewTab(path: string, v: Verbs): PaletteAction[] {
  const open = v.openInNewTab;
  return open ? [runs('new-tab', v.t('commandPalette:palette.do.openInNewTab'), ExternalLink, () => open(path))] : [];
}

function elsewhere(path: string, v: Verbs): PaletteAction[] {
  return [...inNewTab(path, v), runs('copy-link', v.t('commandPalette:palette.do.copyLink'), Link2, () => v.copy(`${window.location.origin}${path}`))];
}

/** A thread as its row shows it, from the app's own list or from the server's search. */
export interface ThreadRef {
  threadId: string;
  workspaceId: string;
  /** What the row calls it: its title, or with none its first message (the app's lists give its words, a search hit the message as sent). Empty with neither. */
  title: string;
  /** The title the thread holds, empty for one without. */
  savedTitle: string;
  spans?: [number, number][];
  /** Where it runs: its automation, or its workspace. */
  where: string;
  at: string | null | undefined;
  /** Pinned to the top of its workspace. */
  pinned: boolean;
  archived?: boolean;
  /** Its handle, which finds it too; absent where none is known. */
  handle?: string;
  /** The bot whose conversation it is (`conversationBotId`), which keeps
   *  the thread's changes to itself. */
  conversationOf?: string;
}

/**
 * What a thread's row can change about it, after the ways to open it: its
 * title (in the palette's field, starting from its title, or for an untitled
 * thread from its first message's words, as the recent rows show them: a
 * search hit's stands for the message as sent, markup and all), its pin (named for what it would do now, as the theme
 * action is), and whether it is archived.
 */
function threadChanges(ref: ThreadRef, v: Verbs): PaletteAction[] {
  if (ref.conversationOf) return [];
  return [
    {
      id: 'rename',
      label: v.t('nav.renameThread'),
      icon: PencilLine,
      effect: 'edit',
      value: ref.savedTitle || sentMessageWords(ref.title),
      placeholder: v.t('commandPalette:palette.rename.placeholder'),
      maxLength: 255, // ThreadUpdateRequest.title, as the sidebar's and the dialog's fields
      save: (title) => v.renameThread(ref, title),
    },
    ...(ref.archived ? [] : [runs('pin', ref.pinned ? v.t('nav.unpinThread') : v.t('nav.pinToTop'), ref.pinned ? PinOff : Pin, () => v.pinThread(ref, !ref.pinned))]),
    ref.archived
      ? runs('unarchive', v.t('thread.unarchive'), ArchiveRestore, () => v.unarchiveThread(ref))
      : runs('archive', v.t('nav.archiveThread'), Archive, () => v.archiveThread(ref)),
  ];
}

export function threadOfList(thread: Thread, names: Names): ThreadRef {
  return {
    threadId: thread.thread_id,
    workspaceId: thread.workspace_id,
    title: threadName(thread),
    savedTitle: thread.title ?? '',
    where: names.workspaceName(thread.workspace_id),
    at: thread.updated_at,
    pinned: !!thread.is_pinned,
    handle: thread.handle || undefined,
    conversationOf: conversationBotId(thread),
  };
}

/**
 * What a row calls a thread a search found: a bot's conversation by its
 * bot's name, as the sidebar's bot row does, where the app holds its bots.
 * The title's matched spans do not mark a name they were not found in.
 */
function hitTitle(
  title: string,
  spans: MatchRange[] | undefined,
  botId: string | undefined,
  names: Names,
): { title: string; spans: MatchRange[] | undefined } {
  const name = botId ? names.botName?.(botId) : undefined;
  return !name || name === title ? { title, spans } : { title: name, spans: undefined };
}

export function threadOfHit(hit: SearchThreadHit, names: Names & { t: T }): ThreadRef {
  const botId = conversationBotId(hit);
  return {
    threadId: hit.thread_id,
    workspaceId: hit.workspace_id,
    ...hitTitle(hit.title, hit.title ? hit.match : undefined, botId, names),
    savedTitle: hit.has_title ? hit.title : '',
    // An automation's thread says which automation runs in it: its title is
    // usually the automation's own words, the same on every run.
    where: hit.automation_name ?? threadWhere(botId, hit.workspace_id, hit.workspace_name, names),
    at: hit.updated_at,
    pinned: hit.is_pinned,
    archived: hit.archived,
    handle: hit.handle || undefined,
    conversationOf: botId,
  };
}

/** The thread a conversation match is in. When it was last active the hit does not say. */
function threadOfTurn(hit: SearchTurnHit, names: Names & { t: T }): ThreadRef {
  const botId = conversationBotId(hit);
  return {
    threadId: hit.thread_id,
    workspaceId: hit.workspace_id,
    title: hitTitle(hit.thread_title, undefined, botId, names).title,
    savedTitle: hit.has_title ? hit.thread_title : '',
    where: threadWhere(botId, hit.workspace_id, hit.workspace_name, names),
    at: null,
    pinned: hit.is_pinned,
    archived: hit.archived,
    conversationOf: botId,
  };
}

/** A thread's row without its actions: how it looks wherever it shows. */
function threadFace(ref: ThreadRef, v: Verbs) {
  return {
    icon: MessageSquare,
    title: ref.title || v.t('commandPalette:palette.untitledThread'),
    meta: [ref.archived && v.t('thread.archived'), ref.where, v.when(ref.at)].filter(Boolean).join(' · '),
    pinned: ref.pinned || undefined,
  };
}

/**
 * A thread's row. Enter opens it where the reader left it, whatever found
 * it; with a match inside it too (`found`), the next action opens it there.
 */
export function threadRow(ref: ThreadRef, v: Verbs, found?: Found): PaletteItem {
  const { threadId, workspaceId, conversationOf: botId } = ref;
  const face = threadFace(ref, v);
  return {
    id: `thread:${threadId}`,
    ...face,
    code: ref.handle,
    spans: ref.spans,
    preview: { kind: 'thread', threadId, conversationOf: botId },
    place: { kind: 'thread', threadId, workspaceId, title: face.title, conversationOf: botId },
    actions: [
      runs('open', v.t('commandPalette:palette.do.open'), MessageSquare, () => v.openThread(threadId, workspaceId)),
      ...(found ? [runs('open-found', v.t('commandPalette:palette.do.openAtMatch'), MessageSquareQuote, () => v.openFound(found, workspaceId))] : []),
      ...elsewhere(threadPath(threadId), v),
      ...threadChanges(ref, v),
    ],
  };
}

/** Where a match was said, and the words to find there. */
export const foundOf = (hit: SearchTurnHit, words: readonly string[]): Found => ({
  threadId: hit.thread_id,
  words: words.join(' '),
  turn: hit.turn_index,
  side: hit.side,
  message: hit.message_id,
  taskId: hit.task_id,
  postId: hit.post_id,
  commentId: hit.comment_id,
  sideChatOf: hit.side_chat_of,
});

/** Who said a match: the reader, the agent that answers there, a subagent, or a group chat's member or bot. */
function speakerOf(hit: SearchTurnHit, botId: string | undefined, v: Verbs): string {
  if (hit.source === 'task') return v.t('commandPalette:palette.subagent');
  if (hit.source === 'post' || hit.side === 'user') return writerName(hit.author, v.t);
  // A bot's conversation lives in Home, but its replies are the bot's.
  return answererName(botId && v.botName?.(botId), v.isHome(hit.workspace_id), v.t);
}

/**
 * A turn that matched. In the search of its own thread every row would name
 * the same thread, so the matched words lead, then who said them and when;
 * elsewhere the thread is the first line and the words the second, after who
 * said them, and Tab searches that thread. `words` are the ones searched for,
 * which the thread opens on. A side chat's match is in its parent's panel, so
 * the row has none of what a thread's row does to the thread.
 */
export function turnRow(hit: SearchTurnHit, words: readonly string[], v: Verbs, { inThread = false } = {}): PaletteItem {
  const { thread_id: threadId, workspace_id: workspaceId, turn_index: turnIndex } = hit;
  const thread = threadOfTurn(hit, v);
  const botId = thread.conversationOf;
  const speaker = speakerOf(hit, botId, v);
  const parent = hit.side_chat_of;
  const found = foundOf(hit, words);
  const actions: Actions = [
    runs('open-at-turn', v.t('commandPalette:palette.do.openAtTurn'), MessageSquareQuote, () => v.openFound(found, workspaceId)),
    runs('open-thread', v.t('commandPalette:palette.do.openThread'), MessageSquare, () => v.openThread(parent ?? threadId, workspaceId)),
    ...elsewhere(foundPath(found), v),
    ...(parent ? [] : threadChanges(thread, v)),
  ];
  const taskId = hit.task_id ?? undefined;
  const messageId = hit.message_id ?? undefined;
  const postId = hit.comment_id ?? hit.post_id ?? undefined;
  const row = {
    id: ['turn', threadId, postId ?? turnIndex, taskId ?? messageId ?? hit.side].join(':'),
    icon: MessageSquareQuote,
    preview: { kind: 'turn', threadId, turnIndex, side: hit.side, messageId, taskId, postId, conversationOf: botId },
    actions,
  } as const;
  if (inThread) {
    return { ...row, title: hit.snippet, spans: hit.matches, meta: [speaker, v.when(hit.turn_at)].filter(Boolean).join(' · ') };
  }
  const { title, pinned } = threadFace(thread, v);
  return {
    ...row,
    title,
    pinned,
    meta: [thread.archived && v.t('thread.archived'), parent && v.t('commandPalette:palette.sideChat'), thread.where, v.when(hit.turn_at)].filter(Boolean).join(' · '),
    detail: { label: speaker, text: hit.snippet, spans: hit.matches },
    place: parent ? undefined : { kind: 'thread', threadId, workspaceId, title, conversationOf: botId },
  };
}

/** The spans past `from`, counted from there. */
export function spansFrom(spans: readonly MatchRange[], from: number): [number, number][] {
  return spans.flatMap(([start, end]): [number, number][] => (end > from ? [[Math.max(start, from) - from, end - from]] : []));
}

/**
 * A file that matched: its name, bold where the query matched it, then the
 * folder it sits in and its workspace. The server's spans run over the whole
 * path, so the name's are the part past the last `/`.
 */
export function fileRow(hit: SearchFileHit, v: Verbs): PaletteItem {
  const { workspace_id: workspaceId, path } = hit;
  const cut = path.lastIndexOf('/') + 1;
  const spans = spansFrom(hit.match, cut);
  return {
    id: `file:${workspaceId}:${path}`,
    icon: fileGlyph(path),
    title: path.slice(cut) || hit.name,
    spans: spans.length > 0 ? spans : undefined,
    meta: [path.slice(0, Math.max(cut - 1, 0)), v.workspaceName(workspaceId, hit.workspace_name)].filter(Boolean).join(' · '),
    actions: [
      runs('open', v.t('commandPalette:palette.do.open'), FileText, () => v.openFile(workspaceId, path)),
      ...inNewTab(workspaceFilePath(workspaceId, path), v),
      runs('copy-path', v.t('commandPalette:palette.do.copyPath'), Copy, () => v.copy(path)),
    ],
  };
}

/** Who a link opens to and what they may do there, for a link that opens as its page. */
function linkAudience({ audience, audience_name: named, shared_by: by }: LinkOpens, t: T): string {
  if (audience === 'public') return t('commandPalette:palette.link.anyone');
  if (by) return named ? t('commandPalette:palette.link.sharedByWith', { by, named }) : t('commandPalette:palette.link.sharedBy', { by });
  return named ? t('commandPalette:palette.link.sharedWith', { named }) : t('commandPalette:palette.link.organization');
}

function linkFacts(opens: LinkOpens, t: T): { icon: PaletteItem['icon']; meta: string; open: string } {
  const { kind, name, place } = opens;
  const icon = kind === 'thread' ? MessageSquare : kind === 'app' ? ExternalLink : fileGlyph(name ?? '');
  const open = t('commandPalette:palette.do.open');
  const canEdit = t('commandPalette:palette.link.canEdit');
  switch (place?.kind) {
    case 'drive': {
      const drive = place.name ? t('commandPalette:palette.link.drive', { name: place.name }) : t('commandPalette:palette.link.yourDrive');
      return { icon, meta: `${drive} · ${canEdit}`, open: t('commandPalette:palette.do.openInDrive') };
    }
    case 'workspace':
      return { icon, meta: [place.name, canEdit].filter(Boolean).join(' · '), open: t('commandPalette:palette.do.openInWorkspace') };
    case 'thread':
      return { icon, meta: t('commandPalette:palette.link.conversation'), open: t('commandPalette:palette.do.openThread') };
    case undefined:
      if (kind === 'app') return { icon, meta: t('commandPalette:palette.link.app'), open };
      // What they may do comes first: a long name behind it is cut short.
      return { icon, meta: `${t('commandPalette:palette.link.viewOnly')} · ${linkAudience(opens, t)}`, open };
  }
}

/** What is known of a pasted link: `opens` once the server says, and `pending` while where it opens is still being read. */
export interface LinkRead {
  opens: LinkOpens | undefined;
  hasDrive: boolean;
  pending: boolean;
}

/**
 * A share link pasted into the field, opened here rather than on its public
 * page: a file beside the chat on screen, where there is one. While it is
 * being read the row is the link itself, and Enter waits, since the page at
 * the link's own route could not open it beside the chat. A read that failed
 * goes to that page, which says why.
 */
export function sharedLinkRow({ code, label, route, within }: SharedLink, { opens, hasDrive, pending }: LinkRead, v: Verbs): PaletteItem {
  const facts = opens && linkFacts(opens, v.t);
  const place = opens ? sharedLinkPlace(code, opens, hasDrive) : null;
  const viewOnly = opens?.kind === 'file' && !opens.place;
  return {
    id: 'shared-link',
    icon: facts?.icon ?? Link2,
    title: opens?.name || label,
    meta: facts?.meta,
    actions: [
      runs('open', facts?.open ?? v.t('commandPalette:palette.do.open'), facts?.icon ?? Link2, () => (place ? v.openPlace(place, within) : v.go(route)), pending),
      ...(viewOnly ? [runs('save-copy', v.t('commandPalette:palette.do.saveCopy'), Copy, () => v.saveShared({ code, name: opens.name || label }))] : []),
      ...inNewTab(route, v),
    ],
  };
}

/**
 * What ⌘↵ (and the Ask row) hands to the agent: `text`, to where new work
 * goes, or in a place's scope to that place's agent, still unsent (a new
 * thread in the workspace, or the thread's own composer; the place is known,
 * so nothing waits). Nothing to ask with no words.
 */
export function askRow(place: Place | null, text: string, v: Verbs): PaletteItem | null {
  const words = text.trim();
  if (!words || (!place && !v.newWork.canStartThread)) return null;
  const row = (meta: string | undefined, action: PaletteAction): PaletteItem => ({
    id: 'ask',
    icon: Sparkles,
    accent: true,
    title: v.t('commandPalette:palette.askTitle', { query: words }),
    meta,
    actions: [action],
  });
  const ask = (run: () => void, pending = false) => runs('ask', v.t('commandPalette:palette.do.ask'), Sparkles, run, pending);
  if (!place) return row(v.newWork.where, ask(() => v.newThread(undefined, { message: words }), v.newWork.pending));
  const agent = v.isHome(place.workspaceId)
    ? v.t('agents.chiefOfStaff')
    : v.t('palette.analystIn', { workspace: place.kind === 'workspace' ? place.name : v.workspaceName(place.workspaceId) });
  return place.kind === 'workspace'
    ? row(agent, ask(() => v.newThread(place.workspaceId, { message: words })))
    : row(v.t('commandPalette:palette.inThisThread', { agent }), ask(() => v.openThread(place.threadId, place.workspaceId, { draftMessage: words })));
}
