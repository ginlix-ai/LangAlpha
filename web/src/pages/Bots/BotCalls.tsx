/**
 * The calls to a workspace bot: what people asked it in the group chats the
 * viewer reaches, and what it answered. Drawn as the bot's own chat is, with
 * its header, and laid out as a group chat is: other people's calls and the
 * bot's answers on the left, each named, and the viewer's own calls on the
 * right. Each call links to its message in its chat, and to the work behind
 * the answer. Nobody writes here: calls are made and answered in their
 * chats, and the viewer's own chat with the bot is one press away.
 *
 * A call and its answers stay together under the call's own time, so two calls
 * answered at once never read as one exchange, nor one answered late as made
 * after the next.
 */
import { useMemo, useRef, type ReactNode } from 'react';
import { Link, Navigate, useNavigate, useParams } from 'react-router';
import { useTranslation } from 'react-i18next';
import { ArrowLeft, ArrowUpRight, Users } from 'lucide-react';
import { PaletteSearchButton } from '@/components/nav/PaletteSearchButton';
import PageLoading from '@/components/PageLoading/PageLoading';
import { usePageTabTitle } from '@/components/PageTabs/usePageTabTitle';
import { SidebarReveal } from '@/components/Sidebar/SidebarReveal';
import { Loader } from '@/components/ui/loader';
import { useBot, useBots } from '@/hooks/useBots';
import { useIsMobile } from '@/hooks/useIsMobile';
import { useUser } from '@/hooks/useUser';
import { useWorkspaceBotCalls } from '@/hooks/useWorkspaceBots';
import { cn } from '@/lib/utils';
import type { Bot, BotShared, ThreadPost, ThreadPostBot } from '@/types/bots';
import type { WorkspaceBotCall } from '@/types/workspaceBots';
import JumpToLatestPill from '@/pages/ChatAgent/components/JumpToLatestPill';
import { BotChatTitle, BotHeaderMenu, BotSettingsButton } from '@/pages/ChatAgent/components/bots/BotChatHeader';
import { BotTimeDivider } from '@/pages/ChatAgent/components/bots/BotTimeDivider';
import { FOOT_ACTION, ReadOnlyFoot } from '@/pages/ChatAgent/components/bots/ReadOnlyFoot';
import { useOpenBotChat } from '@/pages/ChatAgent/components/bots/useOpenBotChat';
import { groupRows } from '@/pages/ChatAgent/components/groupChats/groupRuns';
import { useGroupChatScroll } from '@/pages/ChatAgent/components/groupChats/useGroupChatScroll';
import { CAPTION, LINKED } from '@/pages/ChatAgent/components/messageList/MessageProvenance';
import { SharedThreadContext } from '@/pages/ChatAgent/components/messageList/SharedThreadContext';
import { BotAtWork } from '@/pages/ChatAgent/components/threadPosts/BotRow';
import { ChatBotsContext, chatBotDirectory } from '@/pages/ChatAgent/components/threadPosts/chatBots';
import { ThreadPostRow } from '@/pages/ChatAgent/components/threadPosts/ThreadPostRow';
import { useSharedThreadView } from '@/pages/ChatAgent/hooks/useSharedThreadView';
import { botChatPath, threadPath, workspacePath } from '@/pages/ChatAgent/utils/chatRoutes';
import { foundPath } from '@/pages/ChatAgent/utils/findRoute';

type SharedBot = Bot & { shared: BotShared };

export default function BotCalls() {
  const { botId = '' } = useParams<{ botId: string }>();
  const { t } = useTranslation();
  const { bot, isPending, isError, refetch } = useBot(botId);
  usePageTabTitle(bot ? t('bots:calls.title', { name: bot.name }) : null);

  if (isPending) return <PageLoading variant="pane" />;
  // A person's own bot has one chat, which holds its calls.
  if (bot && !bot.shared) return <Navigate to={botChatPath(bot)} replace state={{ workspaceId: bot.thread_workspace_id }} />;
  if (bot?.shared) return <Calls key={bot.bot_id} bot={bot as SharedBot} />;
  return (
    <div className="flex h-full min-h-0 flex-col bg-(--color-bg-page)">
      <Header />
      {isError ? <LoadFailed onRetry={() => void refetch()} /> : <Gone />}
    </div>
  );
}

function Calls({ bot }: { bot: SharedBot }) {
  const { t } = useTranslation();
  const { user } = useUser();
  const meId = user?.user_id ?? null;
  const feed = useWorkspaceBotCalls(bot.bot_id, bot.shared.workspace_id);
  const openChat = useOpenBotChat();
  const { data: bots } = useBots();
  const { view } = useSharedThreadView(bot.shared.workspace_id, NO_MESSAGES, false, null);
  const rows = useMemo(() => callRows(feed.calls, bot), [feed.calls, bot]);
  const directory = useMemo(
    () => chatBotDirectory({ seated: [], seatedRead: false, posts: rows.map((row) => row.post), mine: bots, meId }),
    [rows, bots, meId],
  );
  const scrollRef = useRef<HTMLDivElement>(null);
  const contentRef = useRef<HTMLDivElement>(null);
  const last = rows[rows.length - 1];
  const scroll = useGroupChatScroll({
    scrollRef,
    contentRef,
    firstKey: rows[0]?.post.key ?? null,
    lastKey: last?.post.key ?? null,
    // Nothing is sent from here: a reader scrolled up is never moved.
    lastMine: false,
    count: rows.length,
    hasMore: feed.hasOlder && !feed.olderFailed,
    loadingOlder: feed.loadingOlder,
    loadOlder: feed.loadOlder,
    active: true,
  });

  let body: ReactNode;
  if (feed.isPending) {
    body = <div className="flex flex-1 items-center justify-center"><Loader size={20} label={t('bots:calls.loading')} /></div>;
  } else if (feed.gone) {
    body = <Gone />;
  } else if (feed.failed) {
    body = <LoadFailed onRetry={() => void feed.refetch()} />;
  } else if (!rows.length) {
    body = (
      <Notice title={t('bots:calls.emptyTitle')} testId="bot-calls-empty">
        {t('bots:calls.emptyBody', { handle: bot.handle })}
      </Notice>
    );
  } else {
    body = (
      <>
        <div className="flex min-h-8 items-start justify-center">
          {feed.loadingOlder && <Loader size={16} label={t('bots:calls.loadingOlder')} />}
          {feed.olderFailed && !feed.loadingOlder && (
            <button
              type="button"
              onClick={() => void feed.loadOlder()}
              className="tap-target rounded-md px-2 py-1 text-xs text-(--color-text-secondary) transition-colors hover:bg-(--color-border-muted)"
            >
              {t('bots:calls.olderFailed')}
            </button>
          )}
        </div>
        <div role="log" aria-live="off" aria-label={t('bots:calls.title', { name: bot.name })} className="mt-auto flex flex-col" data-testid="bot-calls-log">
          {rows.map(({ post, dividerAt, continues }, at) => (
            <div key={post.key} className={at === 0 ? '' : continues ? 'pt-1' : 'pt-4'}>
              {dividerAt !== null && <div className="pb-1.5"><BotTimeDivider time={dividerAt} /></div>}
              <ThreadPostRow
                post={post}
                continues={continues}
                footer={post.author.kind === 'member' ? <CallLine call={post.call} mine={post.author.user_id === meId} /> : null}
              />
              {post.ends && <CallWork call={post.call} bot={bot} />}
            </div>
          ))}
        </div>
      </>
    );
  }

  return (
    <SharedThreadContext value={view}>
      <ChatBotsContext value={directory}>
        <div className="flex h-full min-h-0 flex-col bg-(--color-bg-page)" data-bot-calls="">
          <Header
            bot={bot}
            running={feed.calls.some((call) => call.status === 'running')}
            onScrollToTop={() => scrollRef.current?.scrollTo({ top: 0, behavior: 'smooth' })}
          />
          <div className="relative min-h-0 flex-1">
            <div
              ref={scrollRef}
              onScroll={scroll.onScroll}
              data-calls-scroll=""
              className="h-full overflow-y-auto overscroll-contain [scrollbar-gutter:stable_both-edges]"
            >
              <div ref={contentRef} className="mx-auto flex min-h-full w-full max-w-[50rem] flex-col px-3 pt-4 pb-4 md:px-4">
                {body}
              </div>
            </div>
            <JumpToLatestPill
              visible={!feed.gone && scroll.pill.visible}
              hasNew={scroll.pill.newCount > 0}
              newCount={scroll.pill.newCount}
              onJump={() => scroll.toBottom('smooth')}
            />
          </div>
          {!feed.gone && (
            <div className="mx-auto w-full max-w-[50rem] shrink-0 px-3 pb-[max(0.5rem,env(safe-area-inset-bottom))] md:px-4 md:pb-3">
              <ReadOnlyFoot text={t('bots:calls.readOnly')}>
                <button type="button" className={FOOT_ACTION} data-testid="open-own-chat" onClick={() => openChat(bot)}>
                  {t('bots:calls.openOwn', { name: bot.name })}
                </button>
              </ReadOnlyFoot>
            </div>
          )}
        </div>
      </ChatBotsContext>
    </SharedThreadContext>
  );
}

const NO_MESSAGES: never[] = [];

/** A call, or one of its answers, as the message it is drawn as. */
interface CallPost extends ThreadPost {
  key: string;
  call: WorkspaceBotCall;
  /** The last thing the call has: its work follows. */
  ends: boolean;
}

/** Oldest call first, each with its answers under it, and timed on its own:
 *  a call is often made before the last one's answer came. */
function callRows(calls: readonly WorkspaceBotCall[], bot: SharedBot) {
  return calls.flatMap((call) => {
    const place = { thread_id: call.chat.thread_id, parent_id: call.parent_post_id, to_bots: [], call };
    const posts: CallPost[] = [
      {
        ...place,
        key: call.post_id,
        post_id: call.post_id,
        author: { kind: 'member', user_id: call.caller.user_id, name: call.caller.name },
        text: call.text,
        files: call.files,
        created_at: call.created_at,
        ends: !call.answers.length,
      },
      ...call.answers.map((answer, at): CallPost => ({
        ...place,
        // One answer may stand under two calls it answers.
        key: `${call.post_id}:${answer.post_id}`,
        post_id: answer.post_id,
        author: {
          kind: 'bot',
          user_id: '',
          name: null,
          bot_id: bot.bot_id,
          bot_name: bot.name,
          bot_handle: bot.handle,
          bot_avatar: bot.settings?.avatar,
          owner_name: bot.shared.workspace_name,
          owner_kind: 'workspace',
        },
        text: answer.text,
        files: answer.files,
        created_at: answer.created_at,
        ends: at === call.answers.length - 1,
      })),
    ];
    return groupRows(posts);
  });
}

/** Under a call: the chat it was made in, at its message there, with the
 *  chat's workspace when it is another's; and what became of it, unless the
 *  row after it says so. */
function CallLine({ call, mine }: { call: WorkspaceBotCall; mine: boolean }) {
  const { t } = useTranslation();
  const { chat } = call;
  const title = chat.title || t('bots:groupChat.untitled');
  const where = call.outside
    ? t('bots:calls.inOutsideChat', { chat: title, workspace: chat.workspace_name || t('bots:calls.anotherWorkspace') })
    : t('bots:calls.inChat', { chat: title });
  const state = call.status === 'queued' ? t('bots:calls.queued')
    : call.status === 'failed' ? t('bots:calls.failed')
      : call.status === 'dropped' ? t('bots:calls.dropped') : null;
  return (
    <div className={cn('flex max-w-full min-w-0 items-center gap-x-3', mine && 'flex-row-reverse')}>
      <Link
        to={foundPath({
          threadId: chat.thread_id,
          words: '',
          postId: call.parent_post_id ?? call.post_id,
          commentId: call.parent_post_id ? call.post_id : null,
        })}
        state={{ workspaceId: chat.workspace_id, groupChat: true }}
        className={cn(LINKED, 'tap-target [--tap-target-h:28px]', !mine && '-translate-x-1.5')}
        title={where}
        data-testid="call-chat"
        data-outside={call.outside || undefined}
      >
        <Users aria-hidden="true" className="h-3 w-3 shrink-0" />
        <span className="min-w-0 truncate">{where}</span>
        <ArrowUpRight aria-hidden="true" className="h-3 w-3 shrink-0" />
      </Link>
      {state && (
        <span className={cn(CAPTION, 'shrink-0', call.status === 'failed' && 'text-(--color-loss)')} data-testid="call-state" data-status={call.status}>
          {state}
        </span>
      )}
    </div>
  );
}

/** After a call: the bot at work on it, and the way to the work itself. */
function CallWork({ call, bot }: { call: WorkspaceBotCall; bot: SharedBot }) {
  const { t } = useTranslation();
  const running = call.status === 'running';
  const started = call.status !== 'queued' && call.status !== 'dropped';
  const workId = started ? call.conversation_id : null;
  const caller: ThreadPostBot = {
    bot_id: bot.bot_id,
    name: bot.name,
    handle: bot.handle,
    owner: { user_id: '', name: bot.shared.workspace_name, kind: 'workspace' },
    avatar: bot.settings?.avatar,
  };
  return (
    <>
      {running && (
        <div className={call.answers.length ? 'pt-1' : 'pt-4'}>
          {/* No clock: a call says when it was made, not when its work began. */}
          <BotAtWork continues={call.answers.length > 0} call={{ post_id: call.post_id, answered_in: call.parent_post_id, bot: caller, state: 'working', since: '' }} />
        </div>
      )}
      {workId && (
        <div className="flex pt-1.5">
          <Link
            to={threadPath(workId)}
            state={{ workspaceId: bot.shared.workspace_id }}
            className={cn(LINKED, 'tap-target -translate-x-1.5 [--tap-target-h:28px]')}
            data-testid="call-work"
          >
            <span className="min-w-0 truncate">{t('bots:calls.work')}</span>
            <ArrowUpRight aria-hidden="true" className="h-3 w-3 shrink-0" />
          </Link>
        </div>
      )}
    </>
  );
}

/** The header of the bot's chat, with its Calls side open; with no bot, the
 *  bar and its way back alone. */
function Header({ bot, running = false, onScrollToTop }: { bot?: SharedBot; running?: boolean; onScrollToTop?: () => void }) {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const isMobile = useIsMobile();
  const back = t('workspaces:workspace.backToThreads');
  return (
    <header
      data-chrome="drag"
      className="grid h-[calc(3.25rem+1px)] min-w-0 shrink-0 grid-cols-[minmax(max-content,1fr)_minmax(0,auto)_minmax(max-content,1fr)] items-center gap-1 border-b border-(--color-border-muted) px-2 md:px-4"
    >
      <div className="flex min-w-0 shrink items-center gap-1 md:gap-4">
        <SidebarReveal titlebar />
        <button
          type="button"
          onClick={() => navigate(bot ? workspacePath(bot.shared.workspace_id) : '/chat')}
          className="shrink-0 rounded-md p-2 text-(--color-text-primary) transition-colors hover:bg-(--color-border-muted)"
          title={back}
          aria-label={back}
        >
          <ArrowLeft className="h-5 w-5" />
        </button>
      </div>
      {bot && (
        <BotChatTitle
          bot={bot}
          name={bot.name}
          isMobile={isMobile}
          onScrollToTop={onScrollToTop ?? (() => {})}
          side="calls"
          threadId={null}
          running={running}
          waiting={false}
        />
      )}
      {bot && (
        <div className="flex items-center gap-1 justify-self-end md:gap-2">
          {isMobile && <PaletteSearchButton />}
          {isMobile
            ? <BotHeaderMenu bot={bot} name={bot.name} threadId={null} workspaceId={bot.shared.workspace_id} side="calls" />
            : <BotSettingsButton bot={bot} />}
        </div>
      )}
    </header>
  );
}

function Notice({ title, testId, children }: { title: string; testId: string; children?: ReactNode }) {
  return (
    <div className="flex flex-1 flex-col items-center justify-center gap-1.5 px-6 text-center" data-testid={testId}>
      <h2 className="title-font text-lg font-semibold text-(--color-text-primary)">{title}</h2>
      {children && <div className="max-w-sm text-sm leading-relaxed text-(--color-text-secondary)">{children}</div>}
    </div>
  );
}

function Gone() {
  const { t } = useTranslation();
  return <Notice title={t('bots:calls.goneTitle')} testId="bot-calls-gone">{t('bots:calls.goneBody')}</Notice>;
}

function LoadFailed({ onRetry }: { onRetry: () => void }) {
  const { t } = useTranslation();
  return (
    <div className="flex flex-1 flex-col items-center justify-center gap-3 text-sm text-(--color-text-secondary)" data-testid="bot-calls-failed">
      <p>{t('bots:calls.loadFailed')}</p>
      <button
        type="button"
        onClick={onRetry}
        className="tap-target rounded-md border border-(--color-border-default) px-3 py-1.5 text-(--color-text-primary) transition-colors hover:bg-(--color-border-muted)"
      >
        {t('common.retry')}
      </button>
    </div>
  );
}
