import type { TFunction } from 'i18next';
import type { AnsweredThread, ArtifactComment, ArtifactDestinations, DestinationBot } from '@/types/api';
import type { CommentTarget } from '../../utils/api/artifacts';

/** What the owner asked for: keep the words, queue them for a thread's next send, or send them now. */
export type CommentIntent = 'note' | 'queue' | 'send';

/**
 * Where the owner's words go once a destination is decided. A queue names a
 * thread, since a queued comment waits for that thread's next send, so a
 * queue for a thread not made yet cannot be written.
 */
export type CommentRoute =
  | { kind: 'note' }
  | { kind: 'queue'; threadId: string }
  | { kind: 'send'; to: CommentTarget };

/** One thread a comment can be sent to, or a new one, as the "To:" menu offers it. */
export interface DestinationChoice {
  key: string;
  target: CommentTarget;
  label: string;
  /** The default destination, which a comment takes unless another is picked. */
  isDefault: boolean;
  /** What the menu says beside it in place of "default": why it is the default. */
  tag?: string;
  /** The bot whose own conversation it is, which the menu names in its place. */
  bot?: DestinationBot;
}

/** How many bots a menu lists before the rest are left to its search. */
const BOTS_LISTED = 3;

/** The bots as a menu names them: two that share a name by their handles too. */
function toldApart(bots: readonly DestinationBot[]): DestinationBot[] {
  return bots.map((bot) => (bots.some((b) => b !== bot && b.name === bot.name) ? { ...bot, name: `${bot.name} @${bot.handle}` } : bot));
}

/**
 * The bots a menu lists, so it stays one size however many there are: those
 * whose conversations `first` names, in that order, then the server's.
 */
export function listedBots(bots: readonly DestinationBot[], first: readonly (string | null | undefined)[]): DestinationBot[] {
  const named = first.flatMap((id) => bots.find((b) => b.thread_id === id) ?? []);
  return [...new Set([...named, ...bots])].slice(0, BOTS_LISTED);
}

/**
 * Whether `a` and `b` are one destination: one thread, or a new thread in one
 * workspace. A send to the chat beside (`ArtifactCommentSender.beside`) is the
 * chat's own, which marks its comments itself.
 */
export function sameTarget(a: CommentTarget | null, b: CommentTarget): boolean {
  if (!a) return false;
  return 'threadId' in a
    ? 'threadId' in b && a.threadId === b.threadId
    : 'newThreadIn' in b && a.newThreadIn === b.newThreadIn;
}

/** The thread a destination names; null for a new one. */
export function threadOf(target: CommentTarget | null): string | null {
  return target && 'threadId' in target ? target.threadId : null;
}

/** A target's identity, to tell a pick from the default and to dedupe the menu. */
export function targetKey(target: CommentTarget): string {
  return 'threadId' in target ? `thread:${target.threadId}` : `new:${target.newThreadIn}`;
}

/** A thread as the menus name it: the one beside as "This thread", else its title. */
export function threadLabel(
  t: TFunction,
  thread: Pick<AnsweredThread, 'thread_id' | 'title'>,
  besideThreadId: string | null,
): string {
  if (thread.thread_id === besideThreadId) return t('pageViewer:comments.thisThread');
  return thread.title?.trim() || t('pageViewer:comments.untitledThread');
}

/**
 * Where a file's comments go, read once for every control that sends one:
 * the comment box and its "To:" menu, a card's ⋯ menu and reply box, Send
 * now and Send all, the header's bind, and whether the composer docks under
 * the file. Until the server has answered for the file's record, nothing that
 * needs the default is offered: every file a view shows has its record made
 * as it opens, so that wait is short, and a destination guessed here could
 * disagree with the server's.
 */
export interface CommentDestinations {
  /** Where a comment goes when it names no thread: the bound thread, else what the setting picks. Null while unknown. */
  fallback: CommentTarget | null;
  /** The "To:" menu: the default first, then the bots, the thread beside and the bound thread, each usable. Empty while unknown. */
  choices: DestinationChoice[];
  /** The bots that can take the comments, in the server's order. Empty while unknown, and for a person with none. */
  bots: readonly DestinationBot[];
  /** The bot the file is assigned to, or that handed off the work it came from. Null where neither: a bot's chat beside it is not one. */
  holder: DestinationBot | null;
  /** Binding the file to the thread beside would change where its comments go. */
  canBind: boolean;
  /** A destination as the "To:" menu names it; one the menu leaves out (a comment's own thread) by its `title`. */
  nameOf: (target: CommentTarget, title?: string | null) => string;
  /**
   * Where `intent` takes the words: a new comment's (`comment` null) to the
   * thread picked in its "To:" menu, else the default; an existing one's to
   * the thread it waits for or went to, unless archived, else the default,
   * and nowhere when that thread is one the viewer cannot open. A queue needs a
   * thread, so where the default is a new thread there is only a send. Null
   * where it cannot go yet.
   */
  targetFor: (
    comment: Pick<ArtifactComment, 'thread_id' | 'thread_archived' | 'thread_hidden'> | null,
    intent: CommentIntent,
    picked?: CommentTarget | null,
  ) => CommentRoute | null;
}

/**
 * Whether the file's comments go to `threadId` unless the owner picks
 * another: what decides that the chat's composer docks under the file, since
 * what it sends goes to that thread.
 */
export function defaultsTo(fallback: CommentTarget | null, threadId: string | undefined): boolean {
  return !!fallback && !!threadId && 'threadId' in fallback && fallback.threadId === threadId;
}

/**
 * The menus and routes from the server's answer for one file, read beside
 * the chat's destination (`ArtifactCommentSender.beside`): its thread, or a
 * new one in its workspace while it is a new chat. `destinations` undefined
 * is the wait for that answer.
 */
export function commentDestinations(
  t: TFunction,
  destinations: ArtifactDestinations | undefined,
  beside: CommentTarget | null,
): CommentDestinations {
  const besideThreadId = threadOf(beside);
  const fallback: CommentTarget | null = !destinations
    ? null
    : destinations.default.thread
      ? { threadId: destinations.default.thread.thread_id }
      : { newThreadIn: destinations.default.workspace_id };

  const bots = toldApart(destinations?.bots ?? []);
  const botOf = (threadId: string | null | undefined) => bots.find((b) => b.thread_id === threadId);
  const rule = destinations?.default.rule;
  const holder = (rule === 'bound' || rule === 'bot' ? botOf(threadOf(fallback)) : undefined) ?? null;

  const choices: DestinationChoice[] = [];
  // A new thread in the owner's Home is a Chief of Staff chat: Home has no other kind.
  const home = destinations?.home_workspace_id ?? null;
  const newLabel = (workspaceId: string) =>
    workspaceId === home ? 'pageViewer:comments.newChiefOfStaff' : 'pageViewer:comments.newThread';
  const nameOf = (target: CommentTarget, title: string | null = null): string =>
    choices.find((c) => c.key === targetKey(target))?.label
    ?? ('threadId' in target
      ? threadLabel(t, { thread_id: target.threadId, title }, besideThreadId)
      : t(sameTarget(beside, target) ? 'pageViewer:comments.thisThread' : newLabel(target.newThreadIn)));
  if (destinations) {
    const add = (target: CommentTarget, label: string, isDefault: boolean, tag?: string) => {
      const key = targetKey(target);
      if (!choices.some((c) => c.key === key)) choices.push({ key, target, label, isDefault, ...(tag ? { tag } : {}) });
    };
    const addBot = (bot: DestinationBot, isDefault = false) => {
      const key = targetKey({ threadId: bot.thread_id });
      if (choices.some((c) => c.key === key)) return;
      const tag = bot === holder
        ? t('pageViewer:comments.holderTag')
        : bot.thread_id === besideThreadId ? t('pageViewer:comments.besideTag') : undefined;
      choices.push({ key, target: { threadId: bot.thread_id }, label: bot.name, isDefault, bot, ...(tag ? { tag } : {}) });
    };
    const addThread = (thread: AnsweredThread | null | undefined, isDefault = false, tag?: string) => {
      if (thread?.usable) add({ threadId: thread.thread_id }, threadLabel(t, thread, besideThreadId), isDefault, tag);
    };
    const defaultBot = botOf(threadOf(fallback));
    if (defaultBot) {
      addBot(defaultBot, true);
    } else if (destinations.default.thread) {
      // The chat that last worked on a Drive file says so, since nothing else on the Drive names it.
      const worked = destinations.default.rule === 'worked' ? t('pageViewer:comments.workedTag') : undefined;
      addThread(destinations.default.thread, true, worked);
    } else {
      const fresh = { newThreadIn: destinations.default.workspace_id };
      add(fresh, nameOf(fresh), true);
    }
    for (const bot of bots) addBot(bot);
    addThread(destinations.beside);
    addThread(destinations.bound);
    addThread(destinations.worked, false, t('pageViewer:comments.workedTag'));
    // A file's comment can also start a Chief of Staff chat, in the Home the
    // server names. Already there where the default is a new thread in Home;
    // beside a new Chief of Staff chat it is that chat's first message.
    if (home) {
      const chief = { newThreadIn: home };
      add(chief, nameOf(chief), false);
    }
  }

  // The server names the thread beside only when the owner may send there.
  const canBind = !!besideThreadId && !!destinations
    && destinations.beside?.usable === true
    && holder?.thread_id !== besideThreadId
    && destinations.bound?.thread_id !== besideThreadId;

  const targetFor: CommentDestinations['targetFor'] = (comment, intent, picked = null) => {
    if (intent === 'note') return { kind: 'note' };
    // Its words are for a thread the viewer cannot open; no other takes them.
    if (comment?.thread_hidden) return null;
    // An archived thread takes nothing, so it is no more a destination than a deleted one.
    const own: CommentTarget | null = comment?.thread_id && !comment.thread_archived ? { threadId: comment.thread_id } : null;
    const to = (comment ? own : picked) ?? fallback;
    if (!to) return null;
    if (intent === 'send') return { kind: 'send', to };
    return 'threadId' in to ? { kind: 'queue', threadId: to.threadId } : null;
  };

  return { fallback, choices, bots, holder, canBind, nameOf, targetFor };
}
