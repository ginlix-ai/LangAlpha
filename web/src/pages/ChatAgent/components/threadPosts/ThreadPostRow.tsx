/**
 * A message in a group chat.
 *
 * The viewer's own bot is told apart by looks alone: its avatar a solid disc,
 * its `@handle` tinted in the accent. Anyone else's is quiet, its avatar badged
 * with its owner's picture and its name followed by whose it is. The words
 * "your bot" reach a screen reader only.
 *
 * A member's call to their bots draws as that member's message does (their
 * side, their picture, their name over it), each bot's `@handle` at its head,
 * in the order called, which opens that bot's card. Where another person's
 * bot in the chat shares that name or handle, a quiet owner's name follows
 * the handle of a bot that is not the viewer's. Until a called bot's first
 * post after it, a quiet line under it says where it went, or, once the bot's
 * turn is over, that it did not answer, naming every bot that has not, each
 * with its own owner where another bot here shares its name or handle. While
 * a bot's turn runs the list shows that bot itself at work (`BotAtWork`) and
 * the line leaves it out. A call whose turn was refused (a workspace bot the
 * caller could not run) is over: its caller alone
 * reads a quiet line under the message naming the bot and the server's
 * reason, and the line of where it went leaves it out.
 *
 * A bot's answer draws as another member's message does: its avatar and name
 * (and whose it is) on one line over its bubble; each opens its card. A message that `continues` its sender's run keeps
 * the line of picture and name out.
 *
 * A post that quotes another has it on a line of its own over its bubble.
 * Its files sit under the bubble, in the writer's column; a message of files
 * alone draws no bubble, only the name over them where one is drawn.
 * A message about a place in a file says so over its bubble ("Bo Bell
 * commented on deck.html"), the reader's own too, with the words there under
 * that, as a quote is drawn; both open the file at that place.
 * `CommentRow` draws a comment flat, as a message's tab lists them:
 * picture, name and time on one line, the words under it.
 */
import React, { useContext, type ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { PersonAvatar } from '@/components/organization/PersonAvatar';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { chatTime, formatList } from '@/lib/format';
import { listedFiles } from '@/lib/threadPosts';
import { cn } from '@/lib/utils';
import type { ThreadPost, ThreadPostCall, ThreadPostSpot } from '@/types/bots';
import type { BubbleSender } from '../../session/sharedThread';
import Markdown from '../Markdown';
import { BotReplyBubble } from '../bots/BotReplyBubble';
import { DraftTokenContext, type DraftTokenRenderer } from '../markdown/draftTokenContext';
import { CAPTION } from '../messageList/MessageProvenance';
import { SharedThreadContext } from '../messageList/SharedThreadContext';
import { SentMessageBody } from '../messageList/SentMessageBody';
import { UserBubble } from '../messageList/UserBubble';
import { SENDER_GAP, SENDER_NAME, useSenderPicturePx } from '../messageList/senderLayout';
import { SentQuote } from '../groupChats/postQuote';
import { BotCard } from './BotCard';
import { BotCommentFace, BotCommentName, BotRow, TRIGGER } from './BotRow';
import { PostFiles } from './PostFiles';
import {
  authorRef, calledRefs, ChatBotsContext, clashingOwners, ownerClash, shortOwnerName, type BotRef,
} from './chatBots';

/** What a post says of the bots it called and has no answer from, `bots` by
 *  id: where it went, or that no answer came. A bot shown at work is not
 *  among them, and with none of them left the post says nothing. `refused`
 *  are the viewer's calls on it whose turns were refused, each said apart
 *  with its reason. */
export type Awaiting = {
  state: 'sent' | 'unanswered';
  bots: readonly string[];
  refused?: readonly ThreadPostCall[];
} | null;

interface PostRowProps {
  post: ThreadPost;
  /** A member's post some bot it called has not answered: where it stands. */
  awaiting?: Awaiting;
  /** Sent from here, not yet taken by the server. */
  pending?: boolean;
  /** Follows another message of its sender's: no picture or name of its own. */
  continues?: boolean;
  /** Goes to the post a quote names. */
  onOpenQuote?: (postId: string) => void;
  /** Opens the file of a message about a place in one, there. */
  onOpenSpot?: () => void;
  /** Under the bubble: the line of its comments. */
  footer?: ReactNode;
  /** This browser's copies of its files, by file id: a send from here. */
  localFiles?: ReadonlyMap<string, File> | null;
}

/** A post's files as its row draws them. A post on its way has no id to read them by. */
function filesOf(post: ThreadPost, pending: boolean, localFiles: PostRowProps['localFiles'], end = false) {
  return (
    <PostFiles
      threadId={post.thread_id}
      postId={pending ? null : post.post_id}
      post={post}
      files={listedFiles(post)}
      localFiles={localFiles}
      end={end}
    />
  );
}

export function ThreadPostRow({ post, awaiting = null, pending = false, continues = false, onOpenQuote, onOpenSpot, footer, localFiles }: PostRowProps): React.ReactElement {
  return post.author.kind === 'bot'
    ? <BotPost post={post} continues={continues} onOpenQuote={onOpenQuote} footer={footer} localFiles={localFiles} />
    : <MemberPost post={post} awaiting={awaiting} pending={pending} continues={continues} onOpenQuote={onOpenQuote} onOpenSpot={onOpenSpot} footer={footer} localFiles={localFiles} />;
}

/** A quote on a message that continues a run sits clear of the bubble before it. */
const QUOTE_IN_RUN = 'pt-2';

/** Another person's bot's handle: neutral, where the viewer's own keeps the accent tint. */
const THEIRS_TOKEN: React.CSSProperties = {
  backgroundColor: 'var(--color-bg-hover)',
  boxShadow: '0 0 0 2px var(--color-bg-hover)',
};

/** The called bot's `@handle`, which opens its card, and its owner's name
 *  after it where another person's bot here shares its name or handle. */
function CalledBot({ bot, token, mine, owner }: { bot: BotRef; token: string; mine: boolean; owner: string | null }) {
  const { t } = useTranslation();
  return (
    <>
      <BotCard bot={bot}>
        <button
          type="button"
          aria-label={mine ? `${token}, ${t('bots:threadPost.yourBot')}` : undefined}
          className="draft-token tap-target cursor-default [--tap-target-h:1.6em] outline-hidden focus-visible:ring-2 focus-visible:ring-ring"
          style={mine ? undefined : THEIRS_TOKEN}
          data-testid="post-called-bot"
          data-mine={mine || undefined}
        >
          {token}
        </button>
      </BotCard>
      {owner && (
        <span className="ms-1.5 text-[0.85em] text-(--color-text-tertiary)" data-testid="post-called-owner">{owner}</span>
      )}
    </>
  );
}

/** A member's call to bots, as its words draw it: each bot's `@handle`,
 *  which opens its card, at their head, and the line saying where it went. */
function useCalledBot(post: ThreadPost, awaiting: Awaiting): {
  content: string;
  renderToken: DraftTokenRenderer | null;
  standing: string | null;
  /** A line for each refused call: the bot, and why. */
  refusals: readonly { botId: string; line: string }[];
} {
  const { t } = useTranslation();
  const locale = useLocale();
  const view = useContext(SharedThreadContext);
  const dir = useContext(ChatBotsContext);
  const called = calledRefs(post);
  const handles = called.map((ref) => `@${ref.handle}`);
  // Two owners' bots may share a handle: a repeat carries its place, which no
  // handle can hold, so each is drawn as its own bot.
  const tokens = handles.map((handle, at) => (handles.indexOf(handle) === at ? handle : `${handle}#${at}`));
  // Words sent by a client that kept the handle in them carry it already.
  const content = handles.length && !post.text.startsWith(handles[0]) ? `${tokens.join(' ')} ${post.text}` : post.text;
  const yours = (ref: BotRef) => !!view && view.me.userId === ref.owner.userId;
  // Named with its owner only where another person's bot here could be taken for it.
  const clashes = (ref: BotRef) => ownerClash(dir, ref) && !yours(ref);
  const ownerOf = (ref: BotRef) => ref.owner.name ?? view?.names[ref.owner.userId] ?? null;
  const chipOwner = (ref: BotRef) => (clashes(ref)
    ? t('bots:threadPost.chipOwner', { owner: shortOwnerName(ownerOf(ref), clashingOwners(dir, ref)) || t('sharedWorkspace.someone') })
    : null);
  const byToken = new Map(called.map((ref, at) => [tokens[at], ref]));
  const renderToken: DraftTokenRenderer | null = byToken.size
    ? (text) => {
      const ref = byToken.get(text);
      return ref ? <CalledBot bot={ref} token={`@${ref.handle}`} mine={yours(ref)} owner={chipOwner(ref)} /> : null;
    }
    : null;
  // A post may call bots of several owners (a teammate's, the
  // organization's), so each is named with its own owner where it could be
  // taken for another's.
  const waiting = awaiting ? called.filter((ref) => ref.botId && awaiting.bots.includes(ref.botId)) : [];
  const names = waiting.map((ref) => (clashes(ref)
    ? t('bots:threadPost.ownedBot', { owner: ownerOf(ref) || t('sharedWorkspace.someone'), name: ref.name })
    : ref.name));
  const name = names.length ? formatList(names, locale) : null;
  const standing = !awaiting || !name ? null
    : t(awaiting.state === 'sent' ? 'bots:threadPost.sentTo' : 'bots:threadPost.noAnswer', { name });
  const refusals = (awaiting?.refused ?? []).map((call) => {
    const name = called.find((ref) => ref.botId === call.bot.bot_id)?.name || call.bot.name || t('bots:threadPost.aBot');
    const message = call.refusal?.message?.trim();
    return { botId: call.bot.bot_id, line: message ? t('bots:threadPost.refused', { name, message }) : t('bots:threadPost.noAnswer', { name }) };
  });
  return { content, renderToken, standing, refusals };
}

function MemberPost({ post, awaiting, pending, continues, onOpenQuote, onOpenSpot, footer, localFiles }: Required<Pick<PostRowProps, 'awaiting' | 'pending' | 'continues'>> & PostRowProps) {
  const view = useContext(SharedThreadContext);
  const { user_id: userId, name } = post.author;
  const mine = !!view && view.me.userId === userId;
  const sender: BubbleSender = {
    userId,
    name: name ?? view?.names[userId] ?? null,
    avatarUrl: view?.avatars[userId] ?? null,
    mine,
  };
  const { content, renderToken, standing, refusals } = useCalledBot(post, awaiting);
  const files = filesOf(post, pending, localFiles, mine);
  // Files alone: no bubble, and the name over them as over a bubble.
  const listed = listedFiles(post);
  const spot = post.spot ?? null;
  const bubbled = !!content.trim() || !listed?.length;
  return (
    <div
      data-post-id={post.post_id}
      data-message-role="user"
      data-sender={mine ? undefined : 'theirs'}
      className={cn('flex items-start', mine ? 'justify-end' : 'justify-start')}
    >
      <div className={cn('flex max-w-[80%] min-w-0 flex-col gap-1.5', mine ? 'items-end' : 'items-start')}>
        <UserBubble
          sender={sender}
          continues={continues}
          about={spot?.file && <SpotAbout file={spot.file.name} mine={mine} onOpen={onOpenSpot} />}
          over={(spot || post.quote) && (
            <>
              {spot && <SpotWords spot={spot} onOpen={onOpenSpot} />}
              {post.quote && <SentQuote quote={post.quote} onOpen={onOpenQuote} />}
            </>
          )}
          bare={!bubbled}
          className={cn(pending && 'opacity-70', continues && (spot || post.quote) && QUOTE_IN_RUN)}
        >
          {bubbled ? content.trim() && (
            <DraftTokenContext value={renderToken}>
              <SentMessageBody content={content} isStreaming={false} />
            </DraftTokenContext>
          ) : files}
        </UserBubble>
        {bubbled && listed?.length ? <div className={cn('max-w-full', pending && 'opacity-70')}>{files}</div> : null}
        {standing && <span className={CAPTION} data-testid="post-sent-to">{standing}</span>}
        <Refusals refusals={refusals} className={mine ? 'text-end' : undefined} />
        {footer}
      </div>
    </div>
  );
}

function BotPost({ post, continues, onOpenQuote, footer, localFiles }: Required<Pick<PostRowProps, 'continues'>> & PostRowProps) {
  return (
    <BotRow bot={authorRef(post)!} continues={continues} data-post-id={post.post_id} data-message-role="assistant" data-bot-post="">
      {post.quote && <div className={cn('flex max-w-full min-w-0', continues && QUOTE_IN_RUN)}><SentQuote quote={post.quote} onOpen={onOpenQuote} /></div>}
      {(post.text.trim() || !post.files?.length) && (
        <BotReplyBubble>
          <Markdown variant="chat" content={post.text} className="text-base" />
        </BotReplyBubble>
      )}
      {post.files?.length ? <div className="max-w-full pt-1.5">{filesOf(post, false, localFiles)}</div> : null}
      {footer && <div className="self-stretch pt-1.5">{footer}</div>}
    </BotRow>
  );
}

/**
 * A post drawn flat, as the comments panel lists them, the message they sit
 * under included: the writer's picture, then their name and the time on one
 * line, then the words. A bot is named as in the chat: the viewer's own by
 * its accent avatar alone, anyone else's with whose it is.
 */
export function CommentRow({ post, impliedBotId = null, awaiting = null, pending = false, onOpenQuote, onOpenSpot, localFiles }: Omit<PostRowProps, 'continues' | 'footer' | 'onOpenSpot'> & {
  /** The bot this comment went to with no `@` (`chainBotId`): it reads as
   *  written, with no `@handle` before it. */
  impliedBotId?: string | null;
  /** Opens the file a message is about, at the place. */
  onOpenSpot?: (spot: ThreadPostSpot) => void;
}): React.ReactElement {
  const { t } = useTranslation();
  const locale = useLocale();
  const now = useNow(60_000);
  const view = useContext(SharedThreadContext);
  const px = useSenderPicturePx();
  const at = Date.parse(post.created_at);
  const time = Number.isFinite(at) ? (
    <time dateTime={post.created_at} className="shrink-0 text-xs text-(--color-text-tertiary)" data-testid="comment-time">
      {chatTime(at, locale, now)}
    </time>
  ) : null;
  const isBot = post.author.kind === 'bot';
  return (
    <div
      data-post-id={post.post_id}
      data-message-role={isBot ? 'assistant' : 'user'}
      data-comment=""
      className={cn('flex items-start', SENDER_GAP, pending && 'opacity-70')}
    >
      {isBot ? <BotCommentFace bot={authorRef(post)!} /> : (
        <div className="shrink-0" style={{ width: px }}>
          <PersonAvatar
            name={post.author.name ?? view?.names[post.author.user_id] ?? null}
            avatarUrl={view?.avatars[post.author.user_id] ?? null}
            size={px}
          />
        </div>
      )}
      <div className="flex min-w-0 flex-1 flex-col" data-post-body="">
        <div className="flex min-w-0 items-baseline gap-2">
          {isBot ? <BotCommentName bot={authorRef(post)!} /> : (
            <span className={SENDER_NAME} data-testid="comment-name">
              {post.author.name ?? view?.names[post.author.user_id] ?? t('sharedWorkspace.someone')}
            </span>
          )}
          {time}
        </div>
        {post.spot && post.spot.root_post_id === post.post_id && <SpotLine spot={post.spot} onOpen={onOpenSpot} />}
        {post.quote && <div className="flex min-w-0 pt-1"><SentQuote quote={post.quote} onOpen={onOpenQuote} /></div>}
        {isBot
          ? post.text.trim() && <Markdown variant="chat" content={post.text} className="text-base" />
          : <MemberCommentWords post={post} implied={!!impliedBotId && post.to_bots.length === 1 && post.to_bots[0].bot_id === impliedBotId} awaiting={awaiting} />}
        {post.files?.length ? <div className="pt-1.5">{filesOf(post, pending, localFiles)}</div> : null}
      </div>
    </div>
  );
}

const spotWords = (spot: ThreadPostSpot) => (spot.quote ?? spot.label ?? '').replace(/\s+/g, ' ').trim();

/** After the writer's name, the file a message is about: "commented on deck.html". */
function SpotAbout({ file, mine, onOpen }: { file: string; mine: boolean; onOpen?: () => void }) {
  const { t } = useTranslation();
  const name = 'min-w-0 truncate text-sm leading-5 font-medium text-(--color-text-secondary)';
  return (
    <span className="flex min-w-0 items-baseline gap-1.5" data-post-about="" data-testid="spot-about">
      <span className="shrink-0 text-sm leading-5 text-(--color-text-tertiary)">
        {mine ? t('bots:groupChat.spot.youCommentedOn') : t('bots:groupChat.spot.commentedOn')}
      </span>
      {onOpen ? (
        <button type="button" onClick={onOpen} title={file} className={cn(TRIGGER, name, 'underline-offset-2 transition-colors hover:text-(--color-text-primary) hover:underline')} data-testid="spot-file">
          {file}
        </button>
      ) : <span className={name} title={file}>{file}</span>}
    </span>
  );
}

/** The words at the place a message is about, over its bubble, as a quote is drawn. */
function SpotWords({ spot, onOpen }: { spot: ThreadPostSpot; onOpen?: () => void }) {
  const { t } = useTranslation();
  const words = spotWords(spot);
  if (!words) return null;
  const body = <span className="post-quote-text font-content">{words}</span>;
  if (!onOpen) return <div className="post-quote post-quote--words" data-testid="spot-words">{body}</div>;
  return (
    <button
      type="button"
      onClick={onOpen}
      className="post-quote post-quote--words post-quote--link"
      aria-label={t('bots:groupChat.spot.open', { file: spot.file?.name ?? '', words })}
      data-testid="spot-words"
    >
      {body}
    </button>
  );
}

/** Where in a file the message at the head of its tab is: the file's name and the words there. */
function SpotLine({ spot, onOpen }: { spot: ThreadPostSpot; onOpen?: (spot: ThreadPostSpot) => void }) {
  const { t } = useTranslation();
  const words = spotWords(spot);
  const file = spot.file?.name ?? '';
  const line = words ? t('bots:groupChat.spot.on', { file, words }) : t('bots:groupChat.spot.onFile', { file });
  const tone = 'text-(--color-text-tertiary)';
  if (!onOpen) return <span className={cn('min-w-0 truncate pt-0.5 text-xs', tone)} data-testid="spot-line">{line}</span>;
  return (
    <button
      type="button"
      onClick={() => onOpen(spot)}
      title={line}
      className={cn(TRIGGER, 'flex max-w-full min-w-0 -translate-x-1 px-1 pt-0.5 text-start text-xs transition-colors hover:text-(--color-text-primary)', tone)}
      data-testid="spot-line"
    >
      <span className="min-w-0 truncate">{line}</span>
    </button>
  );
}

function MemberCommentWords({ post, implied, awaiting }: { post: ThreadPost; implied: boolean; awaiting: Awaiting }) {
  const { content, renderToken, standing, refusals } = useCalledBot(post, awaiting);
  const words = implied ? post.text : content;
  return (
    <>
      {words.trim() && (
        <div className="min-w-0 wrap-break-word text-(--color-text-primary)">
          <DraftTokenContext value={renderToken}>
            <SentMessageBody content={words} isStreaming={false} />
          </DraftTokenContext>
        </div>
      )}
      {standing && <span className={cn(CAPTION, 'pt-1')} data-testid="post-sent-to">{standing}</span>}
      <Refusals refusals={refusals} className="pt-1" />
    </>
  );
}

/** Under a message, its writer's calls whose turns were refused, a quiet
 *  line each with the server's reason (out of credits, say). */
function Refusals({ refusals, className }: { refusals: ReturnType<typeof useCalledBot>['refusals']; className?: string }) {
  return refusals.map(({ botId, line }) => (
    <span key={botId} className={cn(CAPTION, className)} data-testid="post-call-refused">{line}</span>
  ));
}
