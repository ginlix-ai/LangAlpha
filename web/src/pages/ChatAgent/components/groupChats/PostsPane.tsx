/**
 * One place of a group chat on screen, the chat itself or a message's
 * comments: its list of posts, which scrolls on its own and keeps to the
 * newest as new ones come, reads older pages as the reader scrolls up, and
 * says so while it loads or when it failed; each post's actions; and the
 * place's composer, which floats over the list's end as a thread's does, so
 * messages run up to its edge. Both places draw through this, so they scroll,
 * quote and send alike.
 */
import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState, type ReactNode, type Ref } from 'react';
import { useLocation } from 'react-router';
import { useTranslation } from 'react-i18next';
import { Loader } from '@/components/ui/loader';
import { toast } from '@/components/ui/use-toast';
import { callKey } from '@/lib/threadPostCalls';
import { postsAwaitingBot } from '@/lib/threadPosts';
import { cn } from '@/lib/utils';
import type { MentionBot } from '@/components/ui/chat-input.botMentions';
import type { ThreadPostCall } from '@/types/bots';
import JumpToLatestPill from '../JumpToLatestPill';
import { BotTimeDivider } from '../bots/BotTimeDivider';
import { useArrival } from '../../hooks/useArrival';
import { readPostFind } from '../../utils/findRoute';
import { markWords, uncover, useWordMarks } from '../chatView/searchMarks';
import { ComposerGround } from '../chatView/ComposerGround';
import { publishComposerHeight } from '../chatView/composerHeight';
import { DRAW_BUDGET_MS } from '../chatView/useTurnJump';
import { BotAtWork } from '../threadPosts/BotRow';
import type { Awaiting } from '../threadPosts/ThreadPostRow';
import { GroupChatComposer, type GroupChatComposerHandle, type GroupChatSend } from './GroupChatComposer';
import { groupRows } from './groupRuns';
import { PostActionsBar } from './PostActions';
import { usePostActions, type ActionTarget, type RowHandlers } from './usePostActions';
import { quoteOf } from './quotedName';
import { useGroupChatScroll } from './useGroupChatScroll';
import type { useGroupChatPosts, ShownPost } from './useGroupChatPosts';
import './postQuote.css';

/** How long a post a quote led to stays marked. */
const FLASH_MS = 1600;

interface PostRenderContext {
  continues: boolean;
  awaiting: Awaiting;
  onOpenQuote: (postId: string) => void;
}

type Place = ReturnType<typeof useGroupChatPosts>;

export function PostsPane({
  kind, place, meId, active, label, empty, lead, leadLine, overlay, renderPost, onComment,
  composerRef, draftKey, bots, answersTo, onSend, disabled, contentClassName,
}: {
  kind: 'chat' | 'comments';
  place: Place;
  meId: string | null;
  /** On screen: the draft is its composer's only while it is. */
  active: boolean;
  /** The list's name for a screen reader. */
  label: string;
  /** What an empty list says. */
  empty: ReactNode;
  /** Drawn over the list, as the first post: the message comments sit under. */
  lead?: ShownPost | null;
  /** Between `lead` and the list. */
  leadLine?: ReactNode;
  /** Floats over the list: a pill of its own. */
  overlay?: ReactNode;
  renderPost: (post: ShownPost, ctx: PostRenderContext) => ReactNode;
  /** Opens a message's comments, with words of it to quote there; `from` is
   *  what focus returns to as they close. None where comments cannot go. */
  onComment?: (post: ShownPost, words: string | null, from: HTMLElement | null) => void;
  composerRef: Ref<GroupChatComposerHandle | null>;
  draftKey: string;
  bots: readonly MentionBot[];
  /** The bot a send goes to when its words call none. */
  answersTo?: MentionBot | null;
  onSend: GroupChatSend;
  disabled?: boolean;
  contentClassName?: string;
}) {
  const { t } = useTranslation();
  const posts = place.posts;
  const grouped = kind === 'chat';
  const rows = useMemo(
    () => (grouped ? groupRows(posts) : posts.map((post) => ({ post, dividerAt: null, continues: false }))),
    [grouped, posts],
  );
  const unanswered = useMemo(() => postsAwaitingBot(posts), [posts]);
  const { calls } = place;
  // Each bot a post called stands on its own: one at work is shown as such,
  // one done without answering is named on the post, and one whose turn was
  // refused says why under it, to its caller.
  const awaitingOf = (post: ShownPost): Awaiting => {
    if (post.pending) return null;
    const bots: string[] = [];
    const refused: ThreadPostCall[] = [];
    for (const { bot_id: botId } of post.to_bots) {
      const key = callKey(post.post_id, botId);
      const refusal = calls.refused.get(key);
      if (refusal) refused.push(refusal);
      else if (unanswered.has(key) && !calls.open?.has(key)) bots.push(botId);
    }
    if (!bots.length && !refused.length) return null;
    return { state: calls.open ? 'unanswered' : 'sent', bots, ...(refused.length ? { refused } : {}) };
  };
  const first = posts[0];
  const last = posts[posts.length - 1];
  const scrollRef = useRef<HTMLDivElement>(null);
  const contentRef = useRef<HTMLDivElement>(null);
  const dockRef = useRef<HTMLDivElement>(null);
  const getDock = useCallback(() => dockRef.current, []);
  const getScroller = useCallback(() => scrollRef.current, []);
  // Before the list first scrolls to its end, which the height is part of.
  useLayoutEffect(() => (dockRef.current ? publishComposerHeight(dockRef.current) : undefined), []);
  const scroll = useGroupChatScroll({
    scrollRef,
    contentRef,
    firstKey: first?.key ?? null,
    lastKey: last?.key ?? null,
    lastMine: !!last && last.author.kind === 'member' && last.author.user_id === meId,
    count: posts.length,
    // A page that failed waits for the button: a list too short to scroll
    // reads back on its own, and would ask again at once for as long as it fails.
    hasMore: place.hasMore && !place.olderFailed,
    loadingOlder: place.loadingOlder,
    loadOlder: place.loadOlder,
    active,
  });

  const actions = usePostActions(scrollRef, active && !place.isPending);
  const { setTarget } = actions;
  const done = () => {
    setTarget(null);
    window.getSelection()?.removeAllRanges();
  };
  const quotePost = (post: ShownPost, words: string | null) => {
    const composer = composerRef && typeof composerRef === 'object' ? composerRef.current : null;
    composer?.quote(quoteOf(post, words));
    done();
  };
  const commentOn = onComment && kind === 'chat'
    ? (post: ShownPost, words: string | null) => {
      const from = document.activeElement instanceof HTMLElement ? document.activeElement : null;
      onComment(post, words, from?.closest<HTMLElement>('[data-post-row]') ?? from);
      done();
    }
    : undefined;

  // Keyboard focus moves one post at a time; the list is one tab stop.
  const [focusKey, setFocusKey] = useState<string | null>(null);
  const keys = useMemo(() => [...(lead ? [lead.key] : []), ...posts.filter((p) => !p.pending).map((p) => p.key)], [lead, posts]);
  const tabKey = focusKey && keys.includes(focusKey) ? focusKey : keys[keys.length - 1] ?? null;

  // Which ask is the newest: one still being read back to gives way to it, to
  // another address, and to the pane being left.
  const askRef = useRef(0);
  useEffect(() => (active ? () => { askRef.current++; } : undefined), [active]);
  const { hold } = useWordMarks(active);
  /** Goes to a message, with any words a search found in it marked. It takes
   *  focus, unless what was asked for is a comment, which its own pane focuses. */
  const openPost = async (postId: string, { query = '', focus = true } = {}) => {
    const ask = ++askRef.current;
    const scrolls = scroll.readerScrolls();
    const found = await place.reveal(postId);
    if (askRef.current !== ask || scroll.readerScrolls() !== scrolls) return;
    if (found !== 'shown') {
      toast({ title: t(`chatView:find.${found}`) });
      return;
    }
    const deadline = performance.now() + DRAW_BUDGET_MS;
    const land = () => {
      const pane = scrollRef.current;
      if (!pane || askRef.current !== ask || scroll.readerScrolls() !== scrolls) return;
      const posts = () => [...pane.querySelectorAll<HTMLElement>(`[data-post-id="${CSS.escape(postId)}"]`)];
      const row = posts()[0]?.closest<HTMLElement>('[data-post-row]');
      if (!row) {
        // An older page just joined on may be drawn some frames after it is read.
        if (performance.now() < deadline) requestAnimationFrame(land);
        else toast({ title: t('chatView:find.failed') });
        return;
      }
      row.removeAttribute('data-post-flash');
      void row.offsetWidth;
      row.setAttribute('data-post-flash', '');
      setTimeout(() => row.removeAttribute('data-post-flash'), FLASH_MS);
      if (focus) row.focus({ preventScroll: true });
      const marks = query ? markWords(pane, posts, query) : null;
      hold(marks);
      const at = marks?.at();
      if (at) uncover(at);
      scroll.toRow(row, marks?.at);
    };
    requestAnimationFrame(land);
  };

  // An address naming a message (a search's hit) goes to it. A comment is in
  // its message's own pane; the chat goes to the message.
  const { search } = useLocation();
  useArrival(active && !place.isPending && !place.isError, () => {
    askRef.current++;
    // Back to the chat as it was before a hit leaves no marks of one.
    hold(null);
    const asked = readPostFind(search);
    if (!asked) return;
    const { postId, commentId, words } = asked;
    if (kind === 'chat') void openPost(postId, commentId ? { focus: false } : { query: words });
    else if (commentId && lead?.post_id === postId) void openPost(commentId, { query: words });
  });

  const rowOf = (post: ShownPost, continues: boolean) => (
    <PaneRow
      post={post}
      continues={continues}
      awaiting={awaitingOf(post)}
      target={actions.target?.key === post.key ? actions.target : null}
      tabbable={post.key === tabKey}
      end={grouped && post.author.kind === 'member' && post.author.user_id === meId}
      handlers={actions.rowHandlers}
      onFocused={setFocusKey}
      onClearTarget={done}
      onQuote={quotePost}
      onComment={commentOn && !post.parent_id ? commentOn : undefined}
      onOpenQuote={(id) => void openPost(id)}
      renderPost={renderPost}
    />
  );

  return (
    <div className="relative min-h-0 flex-1">
      {/* The chat keeps a drawn scrollbar's width free on both sides, so its
          column stays on one axis with the composer over the whole width. */}
      <div
        ref={scrollRef}
        onScroll={scroll.onScroll}
        data-posts-scroll=""
        className={cn('h-full overflow-y-auto overscroll-contain scroll-pb-[var(--composer-h,0px)]', grouped && '[scrollbar-gutter:stable_both-edges]')}
      >
        <div
          ref={contentRef}
          className={cn('flex min-h-full w-full flex-col pt-4 pb-[calc(var(--composer-h,0px)+0.5rem)] *:[--composer-h:initial]', contentClassName)}
        >
          {place.isPending ? (
            <div className="flex flex-1 items-center justify-center">
              <Loader size={20} label={t('chatView:chat.loadingHistory')} />
            </div>
          ) : place.isError ? (
            <div className="flex flex-1 flex-col items-center justify-center gap-3 text-sm" style={{ color: 'var(--color-text-secondary)' }}>
              <p>{kind === 'comments' ? t('bots:groupChat.comments.loadFailed') : t('bots:groupChat.loadFailed')}</p>
              <button
                type="button"
                onClick={() => void place.refetch()}
                className="tap-target rounded-md border px-3 py-1.5 transition-colors hover:bg-(--color-border-muted)"
                style={{ borderColor: 'var(--color-border-default)', color: 'var(--color-text-primary)' }}
              >
                {t('common.retry')}
              </button>
            </div>
          ) : (
            <>
              {lead && rowOf(lead, false)}
              {leadLine}
              {rows.length === 0 && !calls.here.length ? (
                <div className={cn('flex-1', !lead && 'flex')}>{empty}</div>
              ) : (
                <>
                  <div className={cn('flex items-start justify-center', lead && !place.hasMore ? 'min-h-3' : 'min-h-8')}>
                    {place.loadingOlder && <Loader size={16} label={kind === 'comments' ? t('bots:groupChat.comments.loadingOlder') : t('bots:groupChat.loadingOlder')} />}
                    {place.olderFailed && !place.loadingOlder && (
                      <button
                        type="button"
                        onClick={() => void place.loadOlder()}
                        className="tap-target rounded-md px-2 py-1 text-xs transition-colors hover:bg-(--color-border-muted)"
                        style={{ color: 'var(--color-text-secondary)' }}
                      >
                        {kind === 'comments' ? t('bots:groupChat.comments.olderFailed') : t('bots:groupChat.olderFailed')}
                      </button>
                    )}
                  </div>
                  <div
                    role="log"
                    aria-live="off"
                    aria-label={label}
                    className={cn('flex flex-col', !lead && 'mt-auto')}
                    data-testid={kind === 'comments' ? 'comments-log' : 'group-chat-log'}
                  >
                    {rows.map(({ post, dividerAt, continues }, at) => (
                      <div key={post.key} className={continues ? 'pt-1' : at === 0 ? '' : grouped ? 'pt-4' : 'pt-3'}>
                        {dividerAt !== null && <div className="pb-1.5"><BotTimeDivider time={dividerAt} /></div>}
                        {rowOf(post, continues)}
                      </div>
                    ))}
                  </div>
                  {calls.here.map((call, at) => {
                    const follows = at === 0 && last?.author.kind === 'bot' && last.author.bot_id === call.bot.bot_id;
                    return (
                      <div key={call.bot.bot_id} className={grouped ? follows ? 'pt-1' : 'pt-4' : 'pt-3'}>
                        <BotAtWork call={call} continues={grouped && follows} flat={!grouped} />
                      </div>
                    );
                  })}
                </>
              )}
            </>
          )}
        </div>
      </div>
      <JumpToLatestPill
        visible={scroll.pill.visible}
        hasNew={scroll.pill.newCount > 0}
        newCount={scroll.pill.newCount}
        onJump={() => {
          // One still on its way to a message is wanted no more.
          askRef.current++;
          scroll.toBottom('smooth');
        }}
      />
      {overlay}
      <div
        ref={dockRef}
        className={cn(
          'composer-home pointer-events-none absolute inset-x-0 bottom-0 z-10 pt-3 pb-[max(0.5rem,env(safe-area-inset-bottom))] md:pb-3',
          // Set in by the chat's kept scrollbar width, as its messages are.
          grouped
            ? 'px-[calc(0.75rem+var(--composer-ground-gutter,0px)/2)] md:px-[calc(1rem+var(--composer-ground-gutter,0px)/2)]'
            : 'px-3',
        )}
      >
        <div className={cn('pointer-events-auto w-full [--composer-h:initial]', grouped && 'mx-auto max-w-3xl')}>
          <ComposerGround home={getDock} scroller={getScroller} docked={false}>
            <GroupChatComposer
              ref={composerRef}
              draftKey={draftKey}
              place={kind}
              active={active}
              bots={bots}
              answersTo={answersTo}
              onSend={onSend}
              disabled={disabled}
            />
          </ComposerGround>
        </div>
      </div>
    </div>
  );
}

/** One post in the list: the post as its place draws it, and its actions. */
function PaneRow({ post, continues, awaiting, target, tabbable, end, handlers, onFocused, onClearTarget, onQuote, onComment, onOpenQuote, renderPost }: {
  post: ShownPost;
  continues: boolean;
  awaiting: Awaiting;
  target: ActionTarget | null;
  tabbable: boolean;
  end: boolean;
  handlers: RowHandlers;
  onFocused: (key: string) => void;
  onClearTarget: () => void;
  onQuote: (post: ShownPost, words: string | null) => void;
  onComment?: (post: ShownPost, words: string | null) => void;
  onOpenQuote: (postId: string) => void;
  renderPost: (post: ShownPost, ctx: PostRenderContext) => ReactNode;
}) {
  // A post on its way takes no actions yet: it has no id to quote.
  const takes = !post.pending;
  return (
    <div
      data-post-row={post.key}
      data-post-actions={takes ? '' : undefined}
      tabIndex={takes ? (tabbable ? 0 : -1) : undefined}
      {...(takes ? handlers : {})}
      onFocusCapture={() => { if (takes) onFocused(post.key); }}
      onKeyDown={(e) => {
        if (e.target !== e.currentTarget) return;
        if (e.key === 'Escape' && target) {
          e.stopPropagation();
          onClearTarget();
          return;
        }
        if (e.key !== 'ArrowDown' && e.key !== 'ArrowUp') return;
        e.preventDefault();
        const all = Array.from(e.currentTarget.closest('[data-posts-scroll]')?.querySelectorAll<HTMLElement>('[data-post-row][data-post-actions]') ?? []);
        const at = all.indexOf(e.currentTarget);
        all[e.key === 'ArrowDown' ? at + 1 : at - 1]?.focus();
      }}
    >
      {renderPost(post, { continues, awaiting, onOpenQuote })}
      {target && (
        <PostActionsBar
          target={target}
          end={end}
          copyText={post.text}
          onQuote={(words) => onQuote(post, words)}
          // Comments on a place in a file are written over the file, which takes no words to quote.
          onComment={onComment && !(post.spot && target.via === 'selection') ? (words) => onComment(post, words) : undefined}
          onDone={onClearTarget}
        />
      )}
    </div>
  );
}
