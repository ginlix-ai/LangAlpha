/**
 * A group chat message's tab in the workspace panel: the message, its files,
 * its comments and a box to comment in. Comments live inside the thing they
 * are on, so opening another message's comments turns this tab into that
 * message's (`openPost`). The list and the box are the chat's own
 * (`PostsPane`); `@` calls a bot there by the chat's rules, and with none a
 * comment goes where `chainBotId` says, which the line over the box names
 * and can turn off. Escape leaves the tab and gives focus back to the chat.
 */
import { useContext, useEffect, useEffectEvent, useMemo, useRef, type Ref } from 'react';
import { useTranslation } from 'react-i18next';
import { draftKeys, type DraftPostQuote } from '@/lib/composerDrafts';
import type { ThreadPost } from '@/types/bots';
import type { FileTab, FileTabsApi } from '../filePanel/useFileTabs';
import { ChatBotsContext, withBotsOf } from '../threadPosts/chatBots';
import { CommentRow } from '../threadPosts/ThreadPostRow';
import { answeringBot, impliedBots } from './chainBot';
import type { GroupChatComposerHandle } from './GroupChatComposer';
import { GroupChatPanelContext, type GroupChatPanelHost } from './groupChatPanel';
import { PostsPane } from './PostsPane';
import { useChatPost, useGroupChatPosts, type ShownPost } from './useGroupChatPosts';

const asShown = (post: ThreadPost): ShownPost => ({ ...post, key: post.post_id });

export default function PostTabBody({ tab, tabs }: {
  tab: Extract<FileTab, { kind: 'post' }>;
  tabs: Pick<FileTabsApi, 'closeTab' | 'tabs' | 'patchTab'>;
}) {
  const { t } = useTranslation();
  const host = useContext(GroupChatPanelContext);
  // The chat that opened it is gone from around the panel (a share, or a
  // thread's panel that kept the strip): nothing here to read it with.
  if (!host || host.threadId !== tab.threadId) {
    return (
      <p className="px-6 py-10 text-center text-xs text-(--color-text-tertiary)" data-testid="post-tab-gone">
        {t('bots:groupChat.comments.unavailable')}
      </p>
    );
  }
  const onlyTab = tabs.tabs.length === 1;
  return (
    <PostTab
      host={host}
      postId={tab.postId}
      quote={tab.quote}
      onAsked={() => tabs.patchTab(tab.id, (was) => (was.kind === 'post' ? { ...was, quote: undefined } : was))}
      onLeave={() => host.leavePost(tab.postId, () => tabs.closeTab(tab.id), onlyTab)}
    />
  );
}

function PostTab({ host, postId, quote, onAsked, onLeave }: {
  host: GroupChatPanelHost;
  postId: string;
  /** The ask that opened the tab to comment, not yet taken. */
  quote: DraftPostQuote | null | undefined;
  onAsked: () => void;
  onLeave: () => void;
}) {
  const { t } = useTranslation();
  const { threadId, me, bots, sender, overlay, active, onShowing } = host;
  const place = useGroupChatPosts({ threadId, parentId: postId, sender });
  const chatBots = useContext(ChatBotsContext);
  const directory = useMemo(() => withBotsOf(chatBots, place.posts), [chatBots, place.posts]);
  const composerRef = useRef<GroupChatComposerHandle>(null);
  const rootRef = useRef<HTMLDivElement>(null);
  const held = useChatPost(threadId, postId);
  const message = place.parent ?? held;
  const lead = message ? asShown(message) : null;
  const meId = me?.user_id ?? null;
  const answersTo = answeringBot(message, place.posts, bots, meId);
  const implied = useMemo(() => impliedBots(message, place.posts), [message, place.posts]);
  const count = lead?.comments?.count ?? place.posts.filter((p) => !p.pending).length;

  // The chat names no new comments of a message while its tab is up.
  useEffect(() => {
    onShowing([postId]);
    return () => onShowing([]);
  }, [postId, onShowing]);

  // Opened to comment: the box takes focus, with the words chosen to quote.
  // A phone's keyboard waits to be asked for, unless words came with it; the
  // tab itself takes focus then. Brought to the front any other way (its
  // name on the strip), focus stays where the reader put it.
  const arrived = useEffectEvent((words: DraftPostQuote | null) => {
    onAsked();
    if (words) composerRef.current?.quote(words);
    else if (!overlay) composerRef.current?.focus();
    else rootRef.current?.focus({ preventScroll: true });
  });
  useEffect(() => {
    if (quote !== undefined) arrived(quote);
  }, [quote]);

  return (
    <div
      ref={rootRef}
      tabIndex={-1}
      role="region"
      aria-label={t('bots:groupChat.comments.label')}
      className="flex h-full min-h-0 min-w-0 flex-col outline-hidden"
      onKeyDown={(e) => {
        if (e.key !== 'Escape' || e.defaultPrevented) return;
        e.stopPropagation();
        onLeave();
      }}
      data-testid="post-tab"
    >
      <ChatBotsContext value={directory}>
        <PostsPane
          kind="comments"
          place={place}
          meId={meId}
          active={active}
          label={t('bots:groupChat.comments.label')}
          lead={lead}
          leadLine={(
            <div className="flex items-center gap-3 pt-4 pb-1 text-xs text-(--color-text-tertiary)" data-testid="comments-count">
              <span className="shrink-0">{count ? t('bots:groupChat.comments.count', { count }) : t('bots:groupChat.comments.none')}</span>
              <span aria-hidden className="h-px min-w-0 flex-1 bg-(--color-border-muted)" />
            </div>
          )}
          empty={null}
          renderPost={(post, ctx) => (
            <CommentRow
              post={post}
              impliedBotId={implied.get(post.post_id) ?? null}
              pending={post.pending}
              awaiting={ctx.awaiting}
              onOpenQuote={ctx.onOpenQuote}
              onOpenSpot={(spot) => { if (spot.file && spot.file_on) host.openPostFile(spot.file_on, spot.file, { spot: spot.root_post_id }); }}
              localFiles={post.localFiles}
            />
          )}
          composerRef={composerRef as Ref<GroupChatComposerHandle | null>}
          draftKey={draftKeys.comments(threadId, postId)}
          bots={bots}
          answersTo={answersTo}
          onSend={place.send}
          disabled={!me}
          contentClassName="px-4"
        />
      </ChatBotsContext>
    </div>
  );
}
