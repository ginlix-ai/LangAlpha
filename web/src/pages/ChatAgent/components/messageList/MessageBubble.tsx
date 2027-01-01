import { useSharedBubble } from './SharedThreadContext';
import React, { useState, useEffect, useLayoutEffect, useRef, useMemo, memo } from 'react';
import { useTranslation } from 'react-i18next';
import { Check, Copy, GitBranch, Info, Pencil, RefreshCw, RotateCcw, ThumbsDown, ThumbsUp } from 'lucide-react';
import { ThumbDownDialog } from '../ThumbDownSentDialog';
import { copyText } from '@/lib/clipboard';
import { AnimatePresence } from '@/lib/framer';
import { focusIsLost, lastInputWasPointer } from '@/lib/inputModality';
import { useMotionSafe } from '@/lib/reducedMotion';
import { useBotChatMode, useTranscriptDisplay } from '@/lib/transcriptDisplay';
import { BotTurnFoot } from '../bots/BotTurnFoot';
import type { BotTurnInfo } from '../bots/botTurn';
import { CitationMetadataProvider } from '../CitationMetadataContext';
import TextMessageContent, { TurnErrorCard, failureKeepsCard } from '../TextMessageContent';
import { BotReplyBubble } from '../bots/BotReplyBubble';
import { ReportFailure } from '@/components/ui/error-banner';
import { isReportable, planStopOf } from '@/lib/upstreamFailure';
import { ThreadTurnTail } from './ThreadTurnTail';
import { useTouchReveal } from './useTouchReveal';
import { SentMessageBody } from './SentMessageBody';
import { isComputerFailure, type StructuredError } from '@/utils/rateLimitError';
import type { CreditPauseState, TurnModel, MessageProvenance, UserMessage, AnalystProposalState, SubagentTaskRecord, ToolApprovalState } from '@/types/chat';
import { TextShimmer } from '@/components/ui/text-shimmer';
import { AttachmentCard, InlineWidgetDeck } from './attachments';
import { PackUserDecks } from './packUserDecks';
import type { AttachmentData, WidgetChipShape } from './attachments';
import { MessageContentSegments } from './MessageContentSegments';
import { OverflowCollapse, USER_MESSAGE_COLLAPSE_PX } from './OverflowCollapse';
import { useMessageActions } from './MessageActionsContext';
import { useStableHandler } from '@/hooks/useStableHandler';
import { useEditDraft, useEditDraftStore } from '../../hooks/utils/editDrafts';
import { isSteeringUserMessage, sendNowTarget } from './messagePredicates';
import { UserBubble } from './UserBubble';
import { OwnBotChip } from '../bots/OwnBot';
import { DraftTokenContext, type DraftTokenRenderer } from '../markdown/draftTokenContext';
import { useLinkActions } from '../../contexts/LinkActionsContext';
import { SendNowAction } from './SendNowAction';
import { cn } from '@/lib/utils';
import { HomeTurnBadge } from './HomeTurnBadge';
import { ComputerWaitedBadge } from './ComputerWaitedBadge';
import type { HomeFallback } from '@/types/sse';
import { RunModelLabel } from './RunModelLabel';
import { MessageTime } from './MessageTime';
import { replyText, userMessageText } from './messageText';
import { EditMessageField } from './EditMessageField';
import { sentMessageForCopy, sentMessageWords } from './sentMessage';
import { TurnFileCards } from './TurnFileCards';
import { QuietEndLine } from './QuietEndLine';
import type { Waited } from '../../session/computerWait';
import { shownStop } from '../../session/stream/stopBubble';
import type { QuietEnd } from '../../session/wakeupEvents';
import type { ArtifactCommentsShown } from '@/types/api';
import { Loader } from '@/components/ui/loader';
import { useForkButtonState } from '../../hooks/forkMutation';
import { CommentSendBody } from '../artifactComments/CommentSendBody';
import { InPlaceSwap } from '@/components/ui/inPlaceSwap';
import { isFreshSend, playEntrance } from './transcriptMotion';
import { useMessageTyping, useProseReport } from './proseTyping';
import { TurnLiveMark } from './TurnLiveMark';
import type { TurnFile } from '../../utils/turnFiles';
import { isFoldedAway, messageSourceCount } from './foldedAway';
import { isEmptyProjection, showsRunningStep, type ContentProjection } from './contentProjection';
import { isImeComposing } from '@/lib/ime';
import { onScreenKeyboardUp } from '@/lib/visualViewport';
import { EMPTY_OBJ } from './types';
import { CapturedImagesContext } from '../../contexts/CapturedImagesContext';
import type { ContentSegmentRecord, FeedbackResult, FoldState, MessageRecord, ToolCallProcessRecord } from './types';
import type { HtmlWidgetData } from '../../hooks/utils/types';

/** A bot of the reader's in a message they sent. */
const ownBotToken: DraftTokenRenderer = (token) => (token.startsWith('@') ? <OwnBotChip token={token} /> : null);

// --- MessageBubble ---

/** How long Copy shows its check before it turns back. */
const COPIED_MS = 1500;

/** How far a message just sent rises into place, in px. */
const SEND_RISE_PX = 8;

/** The footer's icon buttons: hover changes the fill, a press presses in. */
const ACTION_BUTTON = 'press p-1 min-h-7 min-w-7 inline-flex items-center justify-center rounded hover:bg-(--color-bg-elevated) disabled:opacity-50 disabled:pointer-events-none';
const ICON = 'h-3.5 w-3.5';
const QUIET_INK = { color: 'var(--color-text-tertiary)' };

/** A new chat carrying on from this one through this reply. The button
 *  spins while its fork is made, beside the sidebar's row for it, and every
 *  fork button holds while any fork is, since one runs at a time. The host
 *  shows a refusal and opens the new chat. */
function ForkActionButton({ turnIndex }: { turnIndex: number }): React.ReactElement {
  const { t } = useTranslation();
  const { onForkFromTurn, reportThreadId } = useMessageActions();
  const { forking, held } = useForkButtonState(reportThreadId, turnIndex);
  const label = forking ? t('chatView:chat.actions.forking') : t('chatView:chat.actions.forkFromHere');
  return (
    <button onClick={() => onForkFromTurn?.(turnIndex)} disabled={held} aria-busy={forking} className={ACTION_BUTTON} title={label} aria-label={label}>
      {forking ? <Loader size={12} style={QUIET_INK} /> : <GitBranch className={ICON} style={QUIET_INK} />}
    </button>
  );
}

/** A reply with no segments, an older message's shape, drawn as one block of
 *  prose that reports its typing as a segment's would. */
function SegmentlessText({ messageId, ...props }: { messageId?: string } & Omit<React.ComponentProps<typeof TextMessageContent>, 'onRevealed'>): React.ReactElement | null {
  const report = useProseReport(messageId, 'content');
  return <TextMessageContent {...props} linkHandles onRevealed={report} />;
}

interface MessageBubbleProps {
  message: MessageRecord;
  /** What the bubble draws, as the list projected it
   *  (`projectMessageContent`). */
  contentProjection: ContentProjection;
  /** What the turn said in a bot's conversation (`ConversationVoice.turnSaid`),
   *  on its tail: Copy there copies it, whichever reply posted it. */
  turnSaid?: string;
  /** Backend turn this bubble belongs to (a steering continuation folds back
   *  into the turn it continues). Feedback is addressed by turn, not bubble.
   *  Null for a send the server refused or never got, which has no turn. */
  turnIndex: number | null;
  /** Whether this assistant bubble is the LAST VISIBLE bubble of its backend
   *  turn (steering splits one turn across several bubbles). Regenerate renders
   *  only on the tail. Computed positionally in MessageList. */
  isTurnTail: boolean;
  /** The bubble closes a reply: the turn's tail, or the last bubble before a
   *  steer (`computeReplyEnds`). A folded turn keeps its closing text. */
  endsReply?: boolean;
  /** False for a turn that opened hidden, whose words a regenerate's replay
   *  would drop (see `hiddenOpenerTurns`). */
  canRegenerate?: boolean;
  /** Whether this is the transcript's newest reply. Retry re-runs the
   *  thread's latest attempt, so an older failed reply offers none. */
  isLatestReply?: boolean;
  /** The turn is still running, tool execution and gaps between model calls
   *  included. `message.isStreaming` alone drops between two model calls, and
   *  the deliverables of a running turn are not deliverables yet. */
  isTurnLive?: boolean;
  /** Files this whole turn wrote or pointed at, rendered as cards on the tail. */
  turnFiles?: TurnFile[];
  /** When the turn ended, on its tail once it has; the time its reply shows. */
  completedAt?: number;
  turnModel?: TurnModel;
  mobile?: boolean;
  /** The line closing a wake turn that ended quietly, given to its tail
   *  once the turn has settled. */
  quietEnd?: QuietEnd | null;
  /** This turn's stored rating, or null. */
  feedback?: FeedbackResult | null;
  isLoading?: boolean;
  /** How much of the turn this bubble draws (see `FoldState`). Every bubble of
   *  a turn gets the same value; `unfolded` is the transcript as it always was. */
  fold?: FoldState;
  /** What a bot's chat knows of the turn, on the turn's last bubble, which
   *  draws its foot (`planTurns`); null on every other bubble. */
  botTurn?: BotTurnInfo | null;
  isSubagentView?: boolean;
  readOnly?: boolean;
  allowFiles?: boolean;
  dispatcherContext?: { threadId: string; workspaceId: string } | null;
  /** Another member's message right after another of theirs, in a shared
   *  workspace's thread: drawn without their name and picture
   *  (`continuesSender`). */
  continuesSender?: boolean;
  /** The thread holds this bubble's turn before any work (a compaction ahead
   *  of its first call): the message that opened it has not reached the model
   *  and draws as pending, and the reply draws no indicator under it. */
  held?: boolean;
  /** Its turn waits for a computer that is away (MessageList's `awaitsComputer`). */
  awaitsComputer?: boolean;
  /** Set on a turn a fork borrowed: the thread that holds it, where it is
   *  changed and rated, and where its task cards open. */
  borrowedFrom?: string | null;
}

/**
 * Wrapped with React.memo — safe because updateMessage() in messageHelpers.ts
 * returns the same object reference for unchanged messages. Actions come from
 * MessageActionsContext (one identity-stable object per host), so a streamed
 * chunk never re-renders settled bubbles through a handler identity.
 */
export const MessageBubble = memo(function MessageBubble({ message, contentProjection: projection, turnSaid, turnIndex, isTurnTail, endsReply = isTurnTail, canRegenerate = true, isLatestReply = true, isTurnLive, turnFiles, completedAt, turnModel, mobile, quietEnd, feedback, isLoading, fold = 'unfolded', botTurn = null, isSubagentView, readOnly, allowFiles, dispatcherContext, continuesSender, held = false, awaitsComputer = false, borrowedFrom = null }: MessageBubbleProps): React.ReactElement | null {
  const { onOpenFile, onDownloadFile, onRevealFiles, onOpenSources, onEditMessage, onFocusComposer, editDrafts, onRegenerate, onRetry, onRetryOnPickedModel, onForkFromTurn, onThumbUp, onThumbDown, onThumbDownFollowUp, onSendNow, reportThreadId, feedbackLoading } = useMessageActions();
  const { t } = useTranslation();
  const { streamingMode, toolCallLayout } = useTranscriptDisplay();
  // A bot's chat: its work stays shut, one live bubble while it runs, a small
  // line after, and the actions on hover or a long press.
  const { bot } = useBotChatMode();
  const isUser = (message.role as string) === 'user';
  const isAssistant = (message.role as string) === 'assistant';
  const isPendingDelivery = isUser && (held || (message.isPending as boolean) || (message.steering as boolean) || (message.queued as boolean));
  const attachments = message.attachments as AttachmentData[] | undefined;
  const hasAttachments = isUser && attachments && attachments.length > 0;
  const widgetSnapshots = message.widgetSnapshots as WidgetChipShape[] | undefined;
  const hasWidgetSnapshots = isUser && widgetSnapshots && widgetSnapshots.length > 0;
  const provenance = isUser ? (message.provenance as MessageProvenance | undefined) : undefined;
  const shared = useSharedBubble(message as UserMessage, turnIndex);
  // Another member's message in a shared workspace's thread, drawn at the
  // start under their name, as a group chat draws everyone but the reader.
  const theirs = isUser && !!shared.sender && !shared.sender.mine;
  // A share's reader has none of the sharer's bots.
  const { threads: linksThreads } = useLinkActions();
  // Only the reader's own words keep the end; the agent's and another
  // member's keep the start.
  const atEnd = isUser && !theirs;
  const homeFallback = isUser ? (message.homeFallback as HomeFallback | undefined) : undefined;
  const sendNowId = sendNowTarget(message, { isSubagentView, theirs, held, readOnly, running: !!isTurnLive || !!isLoading });

  // Edit mode lives in the host's draft store, so a reload that remounts the
  // bubble reopens the box with what was typed in it.
  const originalText = (message.content as string) || '';
  const draftKey = { turnIndex, original: originalText, messageId: message.id as string };
  const draftStore = useEditDraftStore(editDrafts);
  const draftText = useEditDraft(draftStore, isUser ? draftKey : null);
  const isEditing = draftText !== undefined;
  const editContent = draftText ?? '';
  const editTextareaRef = useRef<HTMLTextAreaElement>(null);
  const editButtonRef = useRef<HTMLButtonElement>(null);
  // Closing the box unmounts whatever held the focus in it, which would drop
  // a keyboard user on the page's body; the pencil that opened it takes it,
  // or the composer after a save, whose turn hides the pencil while it runs.
  const refocusEditButton = useRef(false);

  // Copy state
  const [copied, setCopied] = useState(false);
  const copyTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  useEffect(() => () => {
    if (copyTimerRef.current) clearTimeout(copyTimerRef.current);
  }, []);

  // Feedback state, seeded from the turn's stored rating. Data, not a lookup
  // callback: the old `getFeedbackForMessage` identity changed on every
  // load/submit and re-seeded EVERY mounted bubble; `feedback` changes only for
  // the turn it belongs to. Seeded in render, so a rating loaded with the
  // thread is drawn rather than crossfaded in a commit later.
  const [feedbackRating, setFeedbackRating] = useState<string | null>(() => (isAssistant && feedback ? feedback.rating : null));
  const [seededFrom, setSeededFrom] = useState(feedback);
  if (seededFrom !== feedback) {
    setSeededFrom(feedback);
    if (isAssistant && feedback) setFeedbackRating(feedback.rating);
  }
  const [showThumbDownModal, setShowThumbDownModal] = useState(false);

  const handleThumbUpClick = async () => {
    if (!onThumbUp || turnIndex === null) return;
    const prevRating = feedbackRating;
    const newRating = prevRating === 'thumbs_up' ? null : 'thumbs_up';
    setFeedbackRating(newRating);
    const result = await onThumbUp(turnIndex);
    if (result === null) setFeedbackRating(prevRating);
    else if (result) setFeedbackRating(result.rating);
  };

  const handleThumbDownSubmit = async (issueCategories: string[], comment: string | null, consentHumanReview: boolean) => {
    if (!onThumbDown || turnIndex === null) return;
    const prevRating = feedbackRating;
    setFeedbackRating('thumbs_down');
    setShowThumbDownModal(false);
    const result = await onThumbDown(turnIndex, issueCategories, comment, consentHumanReview);
    if (result === null) setFeedbackRating(prevRating);
  };

  // The action row is mounted for all normal messages and holds a button's
  // height with none drawn (reserves layout space); its buttons show once
  // streaming settles. Keeping the row's height prevents a ~32px layout jump
  // on sibling messages when streaming ends.
  const canShowActions = !isSubagentView && !readOnly;
  const isStreaming = message.isStreaming as boolean;
  const turnLive = isTurnLive ?? isStreaming;

  // The streaming indicator stays under the turn's last bubble for as long as
  // the turn runs. `isStreaming` is per model call and drops on any
  // content-free finish but a tool call's, so an indicator on it left the turn
  // looking finished between two calls.
  const showIndicator = isAssistant && isTurnTail && turnLive && !held;
  // One live mark at a time: the indicator gives way while answer text types
  // or a step runs (TurnLiveMark). Paragraph delivery shows text whole, so a
  // paragraph held back is a pause, not typing.
  const typing = useMessageTyping(message.id as string, showIndicator);
  // Only a reply's prose holds its turn running while it types, so only a
  // reply reports its typing.
  const replyId = isAssistant ? message.id as string : undefined;
  // A step's row pulses and shimmers, which a reader who asked for less
  // motion has stilled; the status line's glyph keeps turning for them.
  const stepMoves = useMotionSafe() || toolCallLayout === 'status';
  // Whether this bubble has drawn its turn running, so what the end brings
  // (the deck, the Sources pill) arrives in order rather than being there.
  const [sawLive, setSawLive] = useState(!!turnLive);
  if (!sawLive && turnLive) setSawLive(true);

  // Provenance count for the Sources pill, deduped by (source_type,
  // identifier): the same URL fetched twice in one turn counts once. It counts
  // distinct sources (every result URL), so it intentionally runs ahead of the
  // panel's visible row count: the panel groups a whole web search into one
  // deck, but the pill still reports how many pages were actually read.
  const { provenanceRecords, role } = message;
  const sourceCount = useMemo(
    () => messageSourceCount({ role, provenanceRecords }, isSubagentView),
    [role, provenanceRecords, isSubagentView],
  );

  // A bubble its folded turn leaves empty would be an avatar beside a blank
  // column, the same thing `isOrphanAssistantMessage` keeps off screen. The
  // bubble stays in state either way: turn indices are counted positionally
  // over it.
  const ended = shownStop(message, isTurnTail, turnLive);
  // Its turn runs again by itself: the thread's status line says what it waits for.
  const waits = awaitsComputer && ended === 'computer_lost';
  const stop = waits ? undefined : ended;
  // A turn that waits, or is held before its work, has no reply to draw yet.
  const noReplyYet = (waits || (held && isAssistant && !bot)) && isEmptyProjection(projection);
  const foldedAway = noReplyYet || isFoldedAway({ fold, message, projection, isTurnTail, endsReply, sourceCount, bot });
  // The footer row reads the message only through these, so a streaming
  // bubble can reuse its row across chunks: the message is a new object on
  // every chunk, and a row that read it would rebuild its buttons, icons and
  // labels each time while hidden. The two handlers read it when clicked.
  const messageId = message.id as string;
  const hasError = !!message.error;
  const unloaded = !!message.unloaded;
  const failure = hasError ? message.structuredError as StructuredError | undefined : undefined;
  const hasBody = !isEmptyProjection(projection);
  const isSteering = isSteeringUserMessage(message);
  // A send of file comments draws them under its note.
  const artifactComments = isUser ? message.artifactComments as ArtifactCommentsShown | undefined : undefined;
  // A background task outliving its stream leaves both `isStreaming` and
  // `isLoading` false while the turn is still working, and rating or
  // regenerating a reply the task can still change asks about an answer that
  // does not exist yet. `isLoading` stays in the condition on its own account:
  // it hides every other turn's controls while the session loads.
  const turnSettled = canShowActions && !turnLive;
  const showActions = turnSettled && !isLoading;
  // The actions on a turn of the thread's own. A turn a fork borrowed is the
  // original's, shown from there: it keeps the Copy button, and is changed,
  // rated and forked from only in the original. Fork needs only `ownTurn`;
  // the rest also wait out the session's running turn (`ownActions`).
  const ownTurn = turnSettled && !borrowedFrom;
  const ownActions = ownTurn && !isLoading;
  // Retry reruns the thread's latest attempt. A rule's refusal gets the same
  // answer however often it is sent, so it has none; a limit can be lifted.
  const ruled = !!failure?.ruleStop && failure.ruleStop.kind !== 'limit';
  const canRetry = ownActions && isAssistant && hasError && !unloaded && !!onRetry && isLatestReply && !ruled && shared.canRewrite;
  const planStop = !!failure && !!planStopOf(failure);
  // The message waited for its computer and was never sent: the tail offers to
  // send it again, in place of the row for a reply there is none of.
  const neverSent = ownActions && stop === 'not_sent' && !hasBody && isLatestReply && shared.canRewrite;
  // What a card offers itself, beside the footer's Retry: a plan's stop,
  // retry now or on a model picked first; a computer that could not run it,
  // retry once it can.
  const cardActions = canRetry && (planStop || (!!failure && isComputerFailure(failure))) && onRetry
    ? { retry: onRetry, otherModel: onRetryOnPickedModel }
    : undefined;
  // The footer buttons this bubble draws. The row shows, takes the focus and
  // shows its time only when one is drawn.
  const offered = {
    // Steering bubbles get no edit pencil: they're injected mid-turn and have
    // no turn checkpoint of their own, so an edit fork would target the NEXT
    // turn and leave the original steering text in the agent's context. Nor
    // does a send of file comments: an edit sends text, and the comments it
    // carried are no longer queued to go again. Nor another member's
    // message, which the server keeps theirs to rewrite (`canRewrite` already
    // says so for their turn).
    edit: ownActions && isUser && !!onEditMessage && !isSteering && !artifactComments && shared.canRewrite && !theirs,
    // Both roles (a user bubble falls back to message.content).
    copy: showActions,
    thumbUp: ownActions && isAssistant && !hasError && !!onThumbUp,
    thumbDown: ownActions && isAssistant && !hasError && !!onThumbDown,
    // One regenerate per backend turn, on the turn's last bubble:
    // regenerating re-runs the whole turn from its input checkpoint (mid-run
    // steering can't be replayed), so the affordance sits at the end of the
    // full response. A turn that opened hidden has none: that checkpoint
    // lacks the words its context carried.
    regenerate: ownActions && isAssistant && (!hasError || unloaded) && !!onRegenerate && !!isTurnTail && canRegenerate && shared.canRewrite,
    // A plan's stop offers it on its card, beside another model.
    retry: canRetry && !planStop,
    // The conversation through this reply, copied into a new chat. On the
    // turn's last bubble, as regenerate is, since it copies the whole turn.
    // It changes nothing here, so a running turn holds back only its own
    // reply, and the thread's turns need not be the viewer's to rewrite.
    // A bot has one conversation, so its chat offers none.
    fork: !bot && ownTurn && isAssistant && !!isTurnTail && !!onForkFromTurn && turnIndex !== null && (!hasError || hasBody) && !unloaded,
  };
  // A touch reveals a bot's turn: a tap its line, a long press its actions.
  const { revealed, handlers: touchHandlers } = useTouchReveal(bot);
  // A message shows when it was sent and a reply when its turn ended. A
  // steering bubble shows none: replayed, its time is not history time.
  // It sits on the row's inner side, so the buttons keep their place at the
  // edge whatever its length: before a user's buttons, after a reply's.
  const shownAt = isUser ? (isSteering || message.timestampEstimated ? undefined : message.timestamp) : completedAt;
  // A bot's centered divider already gives the day. On the narrowest
  // screens keep copy and retry ahead of ratings so the model still fits.
  const shownTime = <MessageTime value={shownAt} clockOnly={bot && mobile} />;
  const ratingButton = cn(ACTION_BUTTON, turnModel && 'max-[360px]:hidden');
  const handleStartEdit = useStableHandler(() => {
    draftStore.markFocus(draftKey);
    draftStore.put({ ...draftKey, text: originalText });
  });
  // A box that held the focus when a reload took it away takes it back when
  // it shows again, as does one just opened or given back, unless the user is
  // somewhere else by then. A layout effect, so its cleanup runs while the
  // box is still in the document and can tell whether it held the focus.
  useLayoutEffect(() => {
    const el = editTextareaRef.current;
    if (!isEditing || !el) return;
    const key = { turnIndex, original: originalText, messageId };
    if (draftStore.takeFocus(key) && focusIsLost()) {
      el.focus({ preventScroll: true });
      el.setSelectionRange(el.value.length, el.value.length);
    }
    return () => {
      if (document.activeElement === el) draftStore.markFocus(key);
    };
  }, [isEditing, draftStore, turnIndex, originalText, messageId]);

  // A message just sent rises into place under the reader's eye; one drawn
  // from history, a replay or a remount is simply there (see `isFreshSend`).
  // The column moves rather than the row, so the row's box, which the scroll
  // pin measures, is final from the first frame.
  const columnRef = useRef<HTMLDivElement>(null);
  const [enterAsSent] = useState(() => isUser && isFreshSend(message.sentHere === true, message.timestamp));
  useLayoutEffect(() => (
    enterAsSent && columnRef.current ? playEntrance(columnRef.current, SEND_RISE_PX) : undefined
  ), [enterAsSent]);
  // Opening and closing the edit box swaps the column's content in place;
  // the new content fades in rather than snapping. Not on a mount, so a
  // reload that reopens the box draws it as it was.
  const shownEditing = useRef(isEditing);
  useLayoutEffect(() => {
    if (shownEditing.current === isEditing) return;
    shownEditing.current = isEditing;
    return columnRef.current ? playEntrance(columnRef.current) : undefined;
  }, [isEditing]);
  useLayoutEffect(() => {
    if (isEditing || !refocusEditButton.current) return;
    refocusEditButton.current = false;
    if (!focusIsLost()) return;
    if (editButtonRef.current) editButtonRef.current.focus({ preventScroll: true });
    else onFocusComposer?.();
  }, [isEditing, onFocusComposer]);

  const handleCopy = useStableHandler(() => {
    // A quiet turn's closing line stands as its answer, so it is copied too.
    const text = isUser
      ? sentMessageForCopy(userMessageText(message))
      : [turnSaid ?? replyText(message), quietEnd?.status].filter(Boolean).join('\n\n');
    // Confirm only after the write lands (it can reject when the document
    // loses focus); rapid re-copies reset the shared timer instead of
    // stacking timers that would cut the newer indicator short.
    copyText(text).then(() => {
      setCopied(true);
      if (copyTimerRef.current) clearTimeout(copyTimerRef.current);
      copyTimerRef.current = setTimeout(() => setCopied(false), COPIED_MS);
    }).catch(() => {});
  });

  if (foldedAway) return null;

  const closeEdit = () => {
    // A click leaves focus where clicking leaves it: a pencil focused under
    // the pointer would hold the message's actions open.
    refocusEditButton.current = !lastInputWasPointer() && !!columnRef.current?.contains(document.activeElement);
    draftStore.drop(draftKey);
  };

  // A running turn holds the chat, so the edit waits in its box until it ends.
  const handleSubmitEdit = () => {
    if (isLoading) return;
    const trimmed = editContent.trim();
    // Closed first: an edit the session cannot take yet reopens the box.
    closeEdit();
    if (trimmed && trimmed !== originalText.trim()) {
      onEditMessage?.(message.id as string, trimmed);
    }
  };

  const handleEditKeyDown = (e: React.KeyboardEvent<HTMLTextAreaElement>) => {
    if (isImeComposing(e)) return;
    if (e.key === 'Enter' && !e.shiftKey && !onScreenKeyboardUp()) {
      e.preventDefault();
      handleSubmitEdit();
    } else if (e.key === 'Escape') {
      closeEdit();
    }
  };

  // Whether this bubble ends in a deck. The bubble above reads it too: its own
  // bottom padding and the deck's top margin are one gap with two owners, and
  // stacking both is what put ~29px between the reply and its first card.
  const showTurnFiles = !!(
    isAssistant && isTurnTail && !turnLive && onOpenFile
    && (!readOnly || allowFiles) && turnFiles && turnFiles.length > 0
  );

  // The footer actions, built once and placed by role. An assistant bubble
  // shows them on the same line as its Sources pill, above the deliverables, so
  // the turn still ends on the deck rather than on a row of icons; a user
  // bubble keeps them underneath, where there is nothing to share a line with.
  // Always mounted (reserves space), visibility toggled: aria-hidden + inert
  // keep the buttons out of the a11y tree and tab order while opacity-0 is
  // hiding them, so screen readers don't announce "Copy, Thumbs up, ..." for
  // every streaming message. `visible` is what is offered, less what a bot's
  // foot carries on its own line (`botTurnEnd`).
  const actionsRow = (visible: typeof offered): React.ReactNode => {
    if (!canShowActions || isEditing) return null;
    const rowShown = Object.values(visible).some(Boolean);
    return (
  <div
    aria-hidden={!rowShown}
    inert={!rowShown || undefined}
    className={cn(
      'flex flex-wrap gap-1 min-h-7 transition-opacity',
      isAssistant && mobile && turnModel && 'min-w-0 flex-nowrap gap-0',
      // On a phone, leave no blank action row between the question and
      // the bot's reply. Long press and keyboard focus still reveal it.
      bot && mobile && isUser && revealed !== 'actions' && 'sr-only focus-within:not-sr-only group-hover:not-sr-only',
      rowShown
        ? (bot
          // A bot's chat shows them on hover or focus, and on touch after a
          // long press, never as a row standing under every message.
          ? (revealed === 'actions' ? '' : 'opacity-0 group-hover:opacity-100 group-focus-within:opacity-100')
          : 'md:opacity-0 md:group-hover:opacity-100 md:group-focus-within:opacity-100')
        : 'opacity-0 pointer-events-none',
      atEnd ? 'justify-end' : 'justify-start',
      // The top margin belongs to the user placement only: under a bubble the
      // row needs its own gap, while beside the Sources pill the meta row's
      // `items-center` is what puts it on the line.
      isUser && 'mt-0.5',
    )}
  >
    {atEnd && shownTime}
    {visible.edit && (
      <button
        ref={editButtonRef}
        onClick={handleStartEdit}
        className={ACTION_BUTTON}
        title={t('chatView:chat.actions.editMessage')}
      >
        <Pencil className={ICON} style={QUIET_INK} />
      </button>
    )}

    {/* Copy, then assistant-only: ThumbUp -> ThumbDown -> Regenerate/Retry */}
    {visible.copy && (
    <button
      onClick={handleCopy}
      className={ACTION_BUTTON}
      title={copied ? t('chatView:chat.actions.copied') : t('chatView:chat.actions.copyMessage')}
    >
      {/* The check is ink, not a gain: copying is done, not good news. */}
      <InPlaceSwap
        swapped={copied}
        scale
        from={<Copy className={ICON} style={QUIET_INK} />}
        to={<Check className={ICON} style={{ color: 'var(--color-text-primary)' }} />}
      />
    </button>
    )}
    {visible.thumbUp && (
      <button
        onClick={handleThumbUpClick}
        className={ratingButton}
        title={feedbackRating === 'thumbs_up' ? t('chatView:chat.actions.removeRating') : t('chatView:chat.actions.goodResponse')}
      >
        <InPlaceSwap
          swapped={feedbackRating === 'thumbs_up'}
          scale
          from={<ThumbsUp className={ICON} style={QUIET_INK} />}
          to={<ThumbsUp className={ICON} fill="currentColor" style={{ color: 'var(--color-profit)' }} />}
        />
      </button>
    )}
    {visible.thumbDown && (
      <button
        onClick={() => setShowThumbDownModal(true)}
        className={ratingButton}
        title={feedbackRating === 'thumbs_down' ? t('chatView:chat.actions.feedbackSubmitted') : t('chatView:chat.actions.reportIssue')}
      >
        <InPlaceSwap
          swapped={feedbackRating === 'thumbs_down'}
          scale
          from={<ThumbsDown className={ICON} style={QUIET_INK} />}
          to={<ThumbsDown className={ICON} fill="currentColor" style={{ color: 'var(--color-loss)' }} />}
        />
      </button>
    )}
    {visible.regenerate && (
      <button
        onClick={() => onRegenerate?.(messageId)}
        className={ACTION_BUTTON}
        title={t('chatView:chat.actions.regenerate')}
      >
        <RefreshCw className={ICON} style={QUIET_INK} />
      </button>
    )}
    {visible.retry && (
      <button
        onClick={onRetry}
        className={ACTION_BUTTON}
        title={t('chatView:chat.actions.retry')}
      >
        <RotateCcw className={ICON} style={QUIET_INK} />
      </button>
    )}
    {visible.fork && (
      <ForkActionButton turnIndex={turnIndex!} />
    )}
    {!atEnd && shownTime}
    {isAssistant && turnModel && (
      <span className="inline-flex min-w-0 items-center gap-1 self-center pl-1 text-xs text-(--color-text-tertiary)">
        <RunModelLabel model={turnModel} compact={!!mobile} />
      </span>
    )}
  </div>
    );
  };

  // A reply with no segments, in a bot's chat in a bubble of its own.
  const segmentless = (
    <SegmentlessText
      messageId={replyId}
      content={message.content as string}
      isStreaming={message.isStreaming as boolean}
      onOpenFile={onOpenFile}
    />
  );
  // Waiting for a computer may take hours, so the message rests faint and still.
  const resting = isPendingDelivery && awaitsComputer && !isLoading;
  // The message's own words: a pending send's shimmer, else its segments or
  // its text.
  const words = isPendingDelivery && !resting ? (
    <TextShimmer
      as="span"
      className="text-sm [--base-color:var(--color-text-secondary)] [--base-gradient-color:var(--color-text-primary)]"
      duration={1.5}
    >
      {sentMessageWords((message.content as string) || '')}
    </TextShimmer>
  ) : (
    <>
    {/* Render content segments in chronological order. A call streaming
        before any of them draws too, or the turn's first call would show
        nothing until it landed; a widget being written draws as a block. */}
    {isUser && typeof message.content === 'string' ? (
      <DraftTokenContext value={theirs || !linksThreads ? null : ownBotToken}>
        <SentMessageBody content={message.content} isStreaming={message.isStreaming as boolean} onOpenFile={onOpenFile} />
      </DraftTokenContext>
    ) : ((message.contentSegments as ContentSegmentRecord[] | undefined)?.length ?? 0) > 0 || projection.preparingToolCall !== null
      || projection.blocks.length > 0 ? (
      <CitationMetadataProvider toolCallProcesses={(message.toolCallProcesses as Record<string, Record<string, unknown>>) || EMPTY_OBJ}>
      <MessageContentSegments
        contentProjection={projection}
        toolCallProcesses={(message.toolCallProcesses as Record<string, ToolCallProcessRecord>) || EMPTY_OBJ}
        subagentTasks={(message.subagentTasks as Record<string, SubagentTaskRecord>) || EMPTY_OBJ}
        userQuestions={(message.userQuestions as Record<string, Record<string, unknown>>) || EMPTY_OBJ}
        workspaceProposals={(message.workspaceProposals as Record<string, Record<string, unknown>>) || EMPTY_OBJ}
        questionProposals={(message.questionProposals as Record<string, Record<string, unknown>>) || EMPTY_OBJ}
        isStreaming={message.isStreaming as boolean}
        fold={fold}
        isTurnTail={isTurnTail}
        endsReply={endsReply}
        analystProposals={(message.analystProposals as Record<string, AnalystProposalState>) || EMPTY_OBJ}
        secretaryActionProposals={(message.secretaryActionProposals as Record<string, Record<string, unknown>>) || EMPTY_OBJ}
        creditPauses={(message.creditPauses as Record<string, CreditPauseState>) || EMPTY_OBJ}
        toolApprovals={(message.toolApprovals as Record<string, ToolApprovalState>) || EMPTY_OBJ}
        htmlWidgetProcesses={(message.htmlWidgetProcesses as Record<string, HtmlWidgetData> | undefined) || EMPTY_OBJ}
        readOnly={readOnly}
        othersPause={!shared.answersPause}
        dispatcherContext={dispatcherContext}
        messageId={replyId}
        taskThreadId={borrowedFrom}
      />
      </CitationMetadataProvider>
    ) : (
      // Fallback for messages without segments (backward compatibility) - main chat shows text only
      ((message.contentType as string) === 'text' || !(message.contentType as string)) && (
        bot && (message.content as string)?.trim() ? <BotReplyBubble>{segmentless}</BotReplyBubble> : segmentless
      )
    )}
    </>
  );

  // A user's message goes in its bubble, a reply sits on the page itself; the
  // content is the same either way.
  const bubbleContent = (
    <>
      <OverflowCollapse enabled={isUser} maxHeight={USER_MESSAGE_COLLAPSE_PX}>
        <CapturedImagesContext.Provider value={(message.capturedImages as Record<string, string> | undefined) ?? null}>
          {artifactComments ? (
            <CommentSendBody
              shown={artifactComments}
              pending={isPendingDelivery}
              refused={!!message.queueError || !!message.unadmitted}
            >
              {words}
            </CommentSendBody>
          ) : resting ? <div className="opacity-60">{words}</div> : words}
        </CapturedImagesContext.Provider>
      </OverflowCollapse>

      {/* The failure, once, after what the turn produced, which still reads as
          its reply. A turn that produced nothing has the card for its reply. */}
      {failure && (!bot || failureKeepsCard(failure) || !!botTurn?.workOpen) && (
        <div className={hasBody ? 'mt-3' : undefined}>
          <TurnErrorCard err={failure} actions={cardActions} />
          {reportThreadId && isReportable(failure) && (
            <div className="mt-1.5 flex">
              <ReportFailure error={failure} threadId={reportThreadId} unloaded={unloaded} />
            </div>
          )}
        </div>
      )}

      {/* Streaming indicator, for the whole turn (see `showIndicator`). */}
      <AnimatePresence initial={false}>
        {showIndicator && !bot && (
          <TurnLiveMark
            key="streaming-indicator"
            busy={(typing && streamingMode !== 'paragraph') || (stepMoves && showsRunningStep(projection))}
            gap={projection.blocks.length > 0 || (message.content as string)?.trim() ? 12 : 0}
          />
        )}
      </AnimatePresence>
    </>
  );

  return (
    <div
      data-message-id={message.id as string}
      data-message-role={isUser ? 'user' : 'assistant'}
      className={cn('group flex items-start', atEnd ? 'justify-end' : 'justify-start')}
      data-sender={theirs ? 'theirs' : undefined}
    >

      {/* Message content column -- bubble + standalone attachment cards */}
      <div ref={columnRef} {...touchHandlers} className={isUser ? cn('flex flex-col gap-2', isEditing ? 'max-md:w-full md:max-w-[80%]' : 'max-w-[80%]', atEnd ? 'items-end' : 'min-w-0 items-start') : 'w-full min-w-0'}>

        {/* ===== EDIT MODE (user messages) ===== */}
        {isEditing && isUser ? (
          <div className="w-full flex flex-col gap-2">
            {/* Attachment preview cards -- above the edit textarea */}
            {hasAttachments && (
              <div className="flex gap-3 overflow-x-auto">
                {attachments!.map((att, idx) => (
                  <AttachmentCard key={idx} attachment={att} />
                ))}
              </div>
            )}

            {/* The box the composer is: a neutral edge it takes the accent
                on for its field while focused (owns-its-edge), so the field
                draws no edge of its own inside it. */}
            <div
              className="owns-its-edge rounded-xl px-4 py-3 transition-[border-color,box-shadow] ease-out"
              style={{
                border: '1px solid var(--color-border-input)',
                backgroundColor: 'transparent',
                color: 'var(--color-text-primary)',
              }}
            >
              <EditMessageField
                textareaRef={editTextareaRef}
                value={editContent}
                onChange={(text) => draftStore.put({ ...draftKey, text })}
                onKeyDown={handleEditKeyDown}
              />
            </div>

            {/* Info text + Cancel/Save row */}
            <div className="flex flex-col gap-3 md:flex-row md:items-center">
              <div className="flex items-start gap-1.5 flex-1 min-w-0">
                <Info className="h-3.5 w-3.5 shrink-0 mt-0.5" style={{ color: 'var(--color-text-tertiary)' }} />
                <span className="text-xs leading-snug" style={{ color: 'var(--color-text-tertiary)' }}>
                  {t('chatView:chat.editReplacesLater')}
                </span>
              </div>
              <div className="flex gap-2 shrink-0 max-md:justify-end">
                <button
                  onClick={closeEdit}
                  className="press px-4 py-1.5 rounded-full text-sm font-medium"
                  style={{
                    color: 'var(--color-text-primary)',
                    border: '1px solid var(--color-border-muted)',
                  }}
                >
                  {t('common.cancel')}
                </button>
                <button
                  onClick={handleSubmitEdit}
                  disabled={isLoading}
                  className="press px-4 py-1.5 rounded-full text-sm font-medium disabled:opacity-50 disabled:cursor-not-allowed"
                  style={{
                    color: 'var(--color-btn-primary-text)',
                    backgroundColor: 'var(--color-btn-primary-bg)',
                  }}
                >
                  {t('common.save')}
                </button>
              </div>
            </div>
          </div>
        ) : (
        <>
        {/* ===== NORMAL MODE ===== */}
        {isUser ? (
          <>
            <UserBubble
              provenance={provenance} sender={shared.sender} continues={continuesSender} steered={!!message.steeringDelivered} readOnly={readOnly}
              // Cards or files alone show as themselves, with no empty bubble over them.
              bare={!(message.content as string)?.trim() && !artifactComments && !failure}
            >
              {bubbleContent}
            </UserBubble>
            {homeFallback && <HomeTurnBadge fallback={homeFallback} />}
            {isUser && !!message.waited && !isSubagentView && <ComputerWaitedBadge waited={message.waited as Waited} />}
            {sendNowId && onSendNow && <SendNowAction key={sendNowId} id={sendNowId} onSendNow={onSendNow} />}
          </>
        ) : (
          <div
            className={`rounded-lg rounded-tl-none pl-0 pr-0 ${showTurnFiles || (bot && isTurnTail) ? 'pb-0' : 'pb-2 md:pb-3'}`}
            style={{
              backgroundColor: 'transparent',
              border: 'none',
              color: 'var(--color-text-primary)',
            }}
          >
            {bubbleContent}
          </div>
        )}

        {quietEnd && <QuietEndLine end={quietEnd} entering={sawLive} />}

        {/* The turn's deliverables, on its last bubble, directly under the
            reply. A long turn names its files somewhere in the prose or only
            inside a tool call, so the deck gathers them where the reader
            finishes reading, with nothing between. */}
        {showTurnFiles && (
          <TurnFileCards
            files={turnFiles}
            entering={sawLive}
            onOpenFile={onOpenFile}
            onDownloadFile={onDownloadFile}
            onReveal={() => onRevealFiles?.(message.id as string)}
          />
        )}

        {/* The turn's foot: a bot's, on its last bubble, from its live
            bubble to the line it leaves (BotTurnFoot), or a thread's stop
            chip, Sources pill and actions under each reply (ThreadTurnTail). */}
        {isAssistant && (botTurn ? (
          <BotTurnFoot
            turn={botTurn}
            turnIndex={turnIndex}
            // Held ahead of its work (a compaction first), the turn is still
            // live: a bot's chat draws no hold line, so its foot says so.
            running={!!turnLive}
            ended={!turnLive}
            completedAt={completedAt}
            busy={typing}
            failure={failure}
            stopped={stop}
            offered={offered}
            // It sends the thread's last message, so an older turn has none.
            onRetry={isLatestReply ? onRetry : undefined}
            onRegenerate={onRegenerate ? () => onRegenerate(messageId) : undefined}
            sources={sourceCount}
            onOpenSources={onOpenSources ? () => onOpenSources(messageId) : undefined}
            revealed={revealed !== 'none'}
            actions={actionsRow}
          />
        ) : !bot && (
          <ThreadTurnTail
            stopped={stop}
            onSendAgain={neverSent ? onRetry : undefined}
            sources={isSubagentView ? 0 : sourceCount}
            turnLive={!!turnLive}
            belowFiles={showTurnFiles}
            actions={neverSent ? null : actionsRow(offered)}
            onOpenSources={() => onOpenSources?.(messageId)}
          />
        ))}

        {/* Attachment preview cards -- standalone below the bubble */}
        {hasAttachments && (
          <div className="flex gap-3 overflow-x-auto">
            {attachments!.map((att, idx) => (
              <AttachmentCard key={idx} attachment={att} />
            ))}
          </div>
        )}

        {/* Widget context deck -- stacked chip cards below the bubble,
            mirroring the chat-input deck visuals. Read-only: chips are
            scoped to the message that attached them. */}
        {hasWidgetSnapshots && (
          <InlineWidgetDeck snapshots={widgetSnapshots!} />
        )}

        {/* What a pack draws of what this send carried for it (the regions
            and price levels picked on a chart). Read-only. */}
        {isUser && <PackUserDecks message={message as UserMessage} />}
        </>
        )}

        {isUser && actionsRow(offered)}

        {/* ThumbDown feedback modal */}
        {showThumbDownModal && (
          <ThumbDownDialog
            humanReview={shared.humanReview}
            loading={feedbackLoading}
            sent={feedbackRating === 'thumbs_down' ? feedback ?? null : null}
            onSubmit={handleThumbDownSubmit}
            onCancel={() => setShowThumbDownModal(false)}
            onFollowUp={onThumbDownFollowUp && turnIndex !== null
              ? (action) => onThumbDownFollowUp(turnIndex, action)
              : undefined}
            onWithdrawn={() => {
              setFeedbackRating(null);
              setShowThumbDownModal(false);
            }}
          />
        )}
      </div>
    </div>
  );
});
