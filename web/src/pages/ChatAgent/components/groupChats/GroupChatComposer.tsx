/**
 * A group chat's composer, for the chat itself or the comments under one of
 * its messages: words, a quote, files, and `@` to call some of the person's
 * bots (the chat's own, or their others, which join as the message goes), up
 * to `CALLS_MAX`, each answering on its own. Every send is a post to its
 * place, with the bots it calls or none. No model, commands or stop: nothing
 * runs here but the bots called. Under
 * one of the person's own bot's messages the send goes to that bot with no
 * `@` (`answersTo`); the line over the box says so and turns it off.
 *
 * Files come by the + button, a drop on the box or a paste, and upload as
 * they come, by the chat composer's own hook and tiles, with no workspace:
 * they stay with the message, never on a computer. Files alone are a
 * message; a quote alone is not. Send waits while one is uploading or failed.
 *
 * The box empties as the message goes and the place draws it at once; should
 * it not go, the words, the quote and the files come back whole, to the box or,
 * where it closed meanwhile, to the draft it opens with, and sending them
 * again names the same uploads, so the sender's request key answers with a
 * send the server did take. A box written in since keeps what it holds.
 * The draft, quote and files included, is kept as any chat's is, under its
 * place's key.
 */
import { useCallback, useEffect, useId, useImperativeHandle, useLayoutEffect, useMemo, useRef, useState, type Ref } from 'react';
import { flushSync } from 'react-dom';
import { Plus } from 'lucide-react';
import { AnimatePresence } from '@/lib/framer';
import { useTranslation } from 'react-i18next';
import { useIsMobile } from '@/hooks/useIsMobile';
import { useLocale } from '@/hooks/useLocale';
import { formatList } from '@/lib/format';
import { readDraft, type DraftPostQuote } from '@/lib/composerDrafts';
import { isImeComposing } from '@/lib/ime';
import { cn } from '@/lib/utils';
import { storageUser } from '@/lib/userStorage';
import { onScreenKeyboardUp } from '@/lib/visualViewport';
import { botToken, postText, type MentionBot } from '@/components/ui/chat-input.botMentions';
import { ComposerAttachments, DraftTokenLayer, DropOverlay, FilesHoldHint, SendStopButton } from '@/components/ui/chat-input.composerParts';
import { BotMentionList } from '@/components/ui/chat-input.botMentionList';
import { saveDraftBack, useComposerDraft } from '@/components/ui/chat-input.useDraft';
import { useFileAttachments } from '@/components/ui/chat-input.useFileAttachments';
import { useBotMentions } from '@/components/ui/chat-input.useBotMentions';
import { useTextareaFit } from '@/components/ui/chat-input.useTextareaFit';
import '@/components/ui/chat-input.css';
import { useGoesTo } from './chainBot';
import { GoesToLine } from './GoesToLine';
import type { PostDraft, SendOutcome } from './postSend';
import { ComposerQuote } from './postQuote';

export interface GroupChatComposerHandle {
  focus: () => void;
  /** Puts `quote` over the words, in place of any other, and takes focus. */
  quote: (quote: DraftPostQuote) => void;
}

/** Hands the place the words without the bots' `@handle`s, the bots it
 *  calls, and the quote and the uploaded files where there are some. */
export type GroupChatSend = (draft: PostDraft) => Promise<SendOutcome>;

/** Files one message takes. */
const POST_MAX_FILES = 10;

const NO_QUOTES: never[] = [];
const noop = () => {};

export function GroupChatComposer({ ref, draftKey, place = 'chat', active, bots, answersTo = null, onSend, disabled = false }: {
  ref?: Ref<GroupChatComposerHandle>;
  /** Where the draft is kept: the chat's or one message's comments (`draftKeys`). */
  draftKey: string;
  place?: 'chat' | 'comments';
  /** On screen: the draft is this composer's only while it is. */
  active: boolean;
  /** The bots `@` offers; none for a person who may not call one here. */
  bots: readonly MentionBot[];
  /** The bot a send goes to when its words call none: the writer of the
   *  message commented on, where it is the person's own. */
  answersTo?: MentionBot | null;
  onSend: GroupChatSend;
  disabled?: boolean;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const isMobile = useIsMobile();
  const textareaRef = useRef<HTMLTextAreaElement>(null);
  const boxRef = useRef<HTMLDivElement>(null);
  const [box, setBox] = useState<HTMLDivElement | null>(null);
  const attachBox = useCallback((el: HTMLDivElement | null) => {
    boxRef.current = el;
    setBox(el);
  }, []);
  const [message, setMessage] = useState('');
  const [quote, setQuote] = useState<DraftPostQuote | null>(null);
  useImperativeHandle(ref, () => ({
    focus: () => textareaRef.current?.focus(),
    quote: (next) => {
      // Drawn before focus moves, so the box has grown to hold it.
      flushSync(() => setQuote(next));
      textareaRef.current?.focus({ preventScroll: true });
    },
  }), []);

  const mentions = useBotMentions({ textareaRef, message, setMessage, bots });
  const fileInputRef = useRef<HTMLInputElement>(null);
  const attach = useFileAttachments({ disabled, maxFiles: POST_MAX_FILES });
  const { calledBots } = mentions;
  const joining = calledBots.filter((b) => b.joins);
  const goesTo = useGoesTo(calledBots, answersTo);
  const { toBots } = goesTo;
  const noteId = useId();
  const tokens = useMemo(() => bots.filter((b) => b.mine).map(botToken), [bots]);
  const { tokenLayerRef } = useTextareaFit({ textareaRef, chatContainerRef: boxRef, chatContainer: box, message, chipCount: 0, tokenCount: tokens.length });

  const fill = useCallback(({ text, quote: saved }: { text: string; quote?: DraftPostQuote | null }) => {
    setMessage(text);
    setQuote(saved ?? null);
  }, []);
  const { dropDraft, restoringFiles } = useComposerDraft({
    draftKey: active ? draftKey : null,
    text: message,
    mentions: NO_QUOTES,
    commands: NO_QUOTES,
    files: attach.attachedFiles,
    quote,
    fill,
    restoreFiles: attach.restoreFiles,
    forgetFiles: attach.forgetFiles,
  });

  const words = postText(message, calledBots);
  const hasFiles = attach.attachedFiles.length > 0;
  // A file uploading or failed holds the send, and says so beside it; so do
  // a draft's files on their way back.
  const uploadsHold = attach.uploadingCount > 0 || attach.failedCount > 0;
  const canSend = (!!words || hasFiles) && !disabled && !uploadsHold && !restoringFiles;

  // The box as it is now, for a send that settles after it changed or closed.
  const boxNow = useRef({ open: false, empty: true });
  useLayoutEffect(() => {
    boxNow.current = { open: active, empty: !message.trim() && !quote && !hasFiles && !restoringFiles };
  });
  useEffect(() => () => {
    boxNow.current = { open: false, empty: true };
  }, []);

  // Another message may go while one is on its way: each is drawn at once,
  // and each keeps its own files. A quote alone is no message: it needs
  // words or files to answer it.
  const send = useCallback(() => {
    if (!canSend) return;
    // A file too old to name uploads again first; the send waits for it.
    const files = attach.takeFiles();
    if (!files) return;
    const draft = message;
    const quoted = quote;
    // Whose draft this was: another account signed in meanwhile gets none of it.
    const writer = storageUser();
    setMessage('');
    setQuote(null);
    mentions.close();
    dropDraft();
    if (onScreenKeyboardUp()) textareaRef.current?.blur();
    void onSend({ text: words, bots: toBots, ...(quoted ? { quote: quoted } : {}), ...(files.length ? { files } : {}) }).then((outcome) => {
      if (outcome.ok || storageUser() !== writer) return;
      // Uploads the server no longer holds go up again, under new ids.
      const back = files.map((f) => ({ file: f.file, type: f.type, ...(outcome.filesGone ? {} : { attachmentId: f.attachmentId, readyAt: f.readyAt }) }));
      // Given back whole, and only where nothing was written since: a later
      // message must not take this one's files or quote.
      const box = boxNow.current;
      if (box.open) {
        if (!box.empty) return;
        setMessage(draft);
        setQuote(quoted);
        attach.restoreFiles(back);
      } else if (!readDraft(draftKey)) {
        // Closed meanwhile: back as the draft the box opens with.
        saveDraftBack(draftKey, { text: draft, quote: quoted, files: back });
      }
    });
  }, [canSend, attach, message, toBots, quote, mentions, dropDraft, onSend, words, draftKey]);

  const onKeyDown = (e: React.KeyboardEvent<HTMLTextAreaElement>) => {
    if (isImeComposing(e)) return;
    if (mentions.handleKeyDown(e)) {
      // The menu's own Escape: the panel around the box stays open.
      if (e.key === 'Escape') e.stopPropagation();
      return;
    }
    // Backspace in an empty box takes the quote off, as it would a chip.
    if (e.key === 'Backspace' && quote && !message && e.currentTarget.selectionStart === 0) {
      e.preventDefault();
      setQuote(null);
      return;
    }
    if (e.key === 'Enter' && !e.shiftKey && !e.metaKey && !e.ctrlKey && !onScreenKeyboardUp()) {
      e.preventDefault();
      send();
    }
  };

  const onChange = (e: React.ChangeEvent<HTMLTextAreaElement>) => {
    setMessage(e.target.value);
    mentions.detectTrigger(e.target.value, e.target.selectionStart);
  };

  const text = cn('font-content leading-relaxed', isMobile ? 'text-base' : 'text-sm');
  return (
    <div className="relative w-full">
      {/* Over the box, so it stays level with the chat's beside it; filled,
          since messages scroll under it. */}
      {answersTo && !joining.length && (
        <GoesToLine
          id={noteId}
          answersTo={answersTo}
          toBots={toBots}
          called={calledBots.length > 0}
          onToggle={() => { goesTo.toggle(); textareaRef.current?.focus(); }}
          className="bg-(--color-bg-page) px-4 pt-1 pb-1.5"
        />
      )}
      <div
        ref={attachBox}
        data-composer-box
        className="chat-input-container owns-its-edge scroll-mb-2 relative z-10 flex cursor-text flex-col items-stretch rounded-[var(--cs-composer-radius,16px)] border border-[color:var(--color-shell-edge,var(--color-border-input))] bg-(--color-bg-card)"
        onClick={(event) => {
          if (event.target instanceof Element && event.target.closest('button, a, input, [role="group"]')) return;
          textareaRef.current?.focus();
        }}
        // A drop lands in this box alone: the other composer on screen keeps its own.
        onDragEnter={attach.onDragEnter}
        onDragOver={attach.onDragOver}
        onDragLeave={attach.onDragLeave}
        onDrop={attach.onDrop}
        data-testid={place === 'comments' ? 'comment-box' : 'group-chat-box'}
      >
        {quote && <ComposerQuote quote={quote} onRemove={() => { setQuote(null); textareaRef.current?.focus(); }} />}
        {/* The row's own padding shows only while it holds a tile. */}
        <div className="px-3 pt-3 has-[>div:empty]:hidden">
          <ComposerAttachments
            chartImage={null}
            files={attach.attachedFiles}
            onRemoveFile={attach.removeFile}
            onRetryFile={attach.retryFile}
            isMobile={isMobile}
          />
        </div>
        <div className="flex items-end gap-2 py-2 pl-2 pr-3">
          <button
            type="button"
            onClick={(e) => { e.stopPropagation(); fileInputRef.current?.click(); }}
            disabled={disabled}
            className="press tap-target inline-flex h-8 w-8 flex-none items-center justify-center rounded-lg text-(--color-icon-muted) hover:bg-foreground/5 hover:text-(--color-text-muted)"
            aria-label={t('chatView:chat.composer.attachFile')}
            title={t('chatView:chat.composer.attachFile')}
            data-testid="group-chat-attach"
          >
            <Plus className="h-4 w-4" />
          </button>
          <AnimatePresence>
            {mentions.open && (
              <BotMentionList
                key="mentions"
                listRef={mentions.listRef}
                menu={mentions.menu}
                activeIndex={mentions.activeIndex}
                onSelect={mentions.select}
                onHover={mentions.setActiveIndex}
              />
            )}
          </AnimatePresence>
          <div className="relative min-w-0 flex-1 self-center py-1">
            <DraftTokenLayer
              text={message}
              tokens={tokens}
              mentions={NO_QUOTES}
              layerRef={tokenLayerRef}
              onQuotePress={noop}
              onWheel={(e) => { if (textareaRef.current) textareaRef.current.scrollTop += e.deltaY; }}
              className={text}
            />
            <textarea
              ref={textareaRef}
              value={message}
              onChange={onChange}
              onKeyDown={onKeyDown}
              onPaste={attach.handlePaste}
              onBlur={() => setTimeout(mentions.close, 200)}
              onScroll={(e) => { if (tokenLayerRef.current) tokenLayerRef.current.scrollTop = e.currentTarget.scrollTop; }}
              aria-label={place === 'comments' ? t('bots:groupChat.commentLabel') : t('bots:groupChat.messageLabel')}
              placeholder={place === 'comments'
                ? answersTo && toBots.length === 1 && toBots[0] === answersTo ? t('bots:groupChat.answerPlaceholder', { name: answersTo.name }) : (bots.length ? t('bots:groupChat.commentPlaceholderBots') : t('bots:groupChat.commentPlaceholder'))
                : (bots.length ? t('bots:groupChat.placeholderBots') : t('bots:groupChat.placeholder'))}
              className={cn(text, 'relative block w-full resize-none overflow-y-auto border-0 bg-transparent text-(--color-text-primary) placeholder:text-(--color-text-tertiary)')}
              rows={1}
              disabled={disabled}
              aria-describedby={answersTo && !joining.length ? noteId : undefined}
              style={{ minHeight: '1.5em' }}
              data-testid={place === 'comments' ? 'comment-input' : 'group-chat-input'}
            />
          </div>
          {uploadsHold && <span className="min-w-0 shrink self-center"><FilesHoldHint uploading={attach.uploadingCount} failed={attach.failedCount} /></span>}
          <SendStopButton running={false} canSend={canSend} onSend={send} />
        </div>
        <DropOverlay active={attach.isDragging} />
      </div>
      <input
        ref={fileInputRef}
        type="file"
        multiple
        className="hidden"
        tabIndex={-1}
        aria-hidden
        onChange={(e) => {
          if (e.target.files) attach.handleFiles(e.target.files);
          e.target.value = '';
        }}
        data-testid={place === 'comments' ? 'comment-file-input' : 'group-chat-file-input'}
      />
      {joining.length > 0 && (
        <p className="px-4 pt-1.5 text-xs text-(--color-text-tertiary)" data-testid="group-chat-joins-note">
          {t('chatView:chat.mention.joinsNote', { name: formatList(joining.map((b) => b.name), locale), count: joining.length })}
        </p>
      )}
    </div>
  );
}
