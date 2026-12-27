/**
 * The box a group chat's comment on a file is written in: the comment
 * layer's own box (its head, field, discard question and focus), with the
 * chat's `@` to call bots and, under a reply, the line saying which bot it
 * goes to with none (`GoesToLine`). A new spot holds its words until the
 * server has the post; a reply lets go of them as it goes and gets them back
 * should it fail, as the chat's box does: only where nothing was written
 * since, in this box or in one opened again on the same spot.
 */
import { use, useId, useLayoutEffect, useRef, type Dispatch, type SetStateAction } from 'react';
import { useTranslation } from 'react-i18next';
import { useLocale } from '@/hooks/useLocale';
import { formatList } from '@/lib/format';
import { AnimatePresence } from '@/lib/framer';
import { draftKeys, readDraft } from '@/lib/composerDrafts';
import { storageUser } from '@/lib/userStorage';
import { cn } from '@/lib/utils';
import { Button } from '@/components/ui/button';
import { postText, type MentionBot } from '@/components/ui/chat-input.botMentions';
import { BotMentionList } from '@/components/ui/chat-input.botMentionList';
import { useBotMentions } from '@/components/ui/chat-input.useBotMentions';
import '@/components/ui/chat-input.css';
import { DiscardQuestion, DraftHead } from '../viewers/html/comments/CommentComposer';
import { useComposerFocus } from '../viewers/html/comments/useComposerFocus';
import { CommentField, FieldFrame } from '../viewers/html/comments/CommentField';
import type { CommentCall, StoreComposerProps } from '../viewers/html/comments/commentStore';
import { useSubmitting } from '../viewers/html/comments/useSubmitting';
import { answeringBot, useGoesTo } from './chainBot';
import { GoesToLine } from './GoesToLine';
import { GroupChatPanelContext } from './groupChatPanel';
import { isSpotComment, spotAuthors } from './postSpots';

const NO_BOTS: readonly MentionBot[] = [];

export default function SpotComposer({ value, onChange, placeholder, onSubmit, mode, replyTo }: StoreComposerProps) {
  const { t } = useTranslation();
  const locale = useLocale();
  const host = use(GroupChatPanelContext);
  const bots = host?.bots ?? NO_BOTS;
  const rootRef = useRef<HTMLDivElement>(null);
  const fieldRef = useRef<HTMLTextAreaElement>(null);
  useComposerFocus({ mode, rootRef, fieldRef });
  // The words as they are now, for a send that settles after more were written.
  const latest = useRef(value);
  useLayoutEffect(() => {
    latest.current = value;
  });
  const setMessage: Dispatch<SetStateAction<string>> = (next) => onChange(typeof next === 'function' ? next(latest.current) : next);
  const mentions = useBotMentions({ textareaRef: fieldRef, message: value, setMessage, bots });
  const { calledBots } = mentions;
  const joining = calledBots.filter((b) => b.joins);
  const { busy, run } = useSubmitting();

  // Under a reply, the writer's own bot that spoke last in the chain answers
  // with no `@`; a new spot calls none.
  const chain = replyTo && isSpotComment(replyTo) ? replyTo : null;
  const answersTo = chain ? answeringBot(null, spotAuthors(chain), bots, host?.me?.user_id ?? null) : null;
  const goesTo = useGoesTo(calledBots, answersTo);
  const { toBots } = goesTo;
  const shownLine = joining.length ? null : answersTo ?? calledBots[0] ?? null;
  const noteId = useId();

  const drafting = mode.kind === 'reply' ? null : mode;
  const embedded = mode.kind !== 'over';
  const autoFocus = drafting?.takesFocus ?? false;
  const empty = !value.trim();

  const submit = () => {
    if (empty || busy) return;
    // The words without the `@`s that called bots, which the post names.
    const call: CommentCall = { text: postText(value, calledBots), bots: toBots };
    if (!replyTo) {
      void run(() => onSubmit(call));
      return;
    }
    const words = value;
    // The reply's kept draft (`spotStores`), which a box opened again since reads and writes.
    const kept = host ? draftKeys.spot(host.threadId, replyTo.comment_id) : null;
    // Whose words these were: another account signed in meanwhile gets none of them.
    const writer = storageUser();
    onChange('');
    mentions.close();
    void onSubmit(call).catch(() => {
      // Given back where the box is still empty; anything written since stays.
      if (storageUser() !== writer || latest.current.trim() || (kept && readDraft(kept)?.text.trim())) return;
      onChange(words);
    });
  };

  const shownPlaceholder = answersTo && toBots.length === 1 && toBots[0] === answersTo
    ? t('bots:groupChat.answerPlaceholder', { name: answersTo.name })
    : bots.length ? t('bots:groupChat.commentPlaceholderBots') : placeholder;
  const buttonSize = embedded ? 'h-6 rounded-md' : 'h-7 rounded-lg';

  return (
    <FieldFrame ref={rootRef} data-comment-composer="" inline={embedded}>
      <DraftHead mode={mode} />
      <div className="relative">
        <AnimatePresence>
          {mentions.open && (
            <BotMentionList
              key="mentions"
              listRef={mentions.listRef}
              menu={mentions.menu}
              activeIndex={mentions.activeIndex}
              onSelect={mentions.select}
              onHover={mentions.setActiveIndex}
              inFlow
            />
          )}
        </AnimatePresence>
        <CommentField
          ref={fieldRef}
          value={value}
          onChange={(next) => {
            onChange(next);
            mentions.detectTrigger(next, fieldRef.current?.selectionStart ?? next.length);
          }}
          onEnter={submit}
          onKeyFirst={(e) => {
            if (!mentions.handleKeyDown(e)) return false;
            // The menu's own Escape: the box around it stays open.
            if (e.key === 'Escape') e.stopPropagation();
            return true;
          }}
          onBlur={() => setTimeout(mentions.close, 200)}
          held={busy}
          inline={embedded}
          placeholder={shownPlaceholder}
          aria-label={mode.kind === 'over' ? mode.head : shownPlaceholder}
          aria-describedby={shownLine ? noteId : undefined}
          autoFocus={autoFocus}
          data-page-draft={autoFocus || undefined}
          data-menu-open={mentions.open || undefined}
          data-testid="spot-input"
        />
      </div>
      {joining.length > 0 && (
        <p className="text-xs text-(--color-text-tertiary)" data-testid="spot-joins-note">
          {t('chatView:chat.mention.joinsNote', { name: formatList(joining.map((b) => b.name), locale), count: joining.length })}
        </p>
      )}
      <div className="flex min-h-7 flex-wrap items-center gap-1">
        {drafting?.confirmDiscard ? (
          <DiscardQuestion mode={drafting} buttonSize={buttonSize} fieldRef={fieldRef} />
        ) : (
          <>
            {shownLine && (
              <GoesToLine
                id={noteId}
                answersTo={shownLine}
                toBots={toBots}
                called={calledBots.length > 0}
                onToggle={() => { goesTo.toggle(); fieldRef.current?.focus({ preventScroll: true }); }}
                className="mr-auto"
              />
            )}
            <Button
              type="button"
              size="sm"
              className={cn(buttonSize, 'ml-auto shrink-0 gap-1 px-2 text-xs')}
              disabled={empty || busy}
              aria-keyshortcuts="Enter"
              onClick={submit}
              data-testid="spot-send"
            >
              {t('pageViewer:comments.comment')}
              <span aria-hidden className="text-[11px] opacity-60 pointer-coarse:hidden">↵</span>
            </Button>
          </>
        )}
      </div>
    </FieldFrame>
  );
}
