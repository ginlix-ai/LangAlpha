import React, { useState, useEffect, useLayoutEffect, useMemo, useCallback, useRef, memo } from 'react';
import ActivityBlock from '../ActivityBlock';
import type { ActivityItem } from './activityTypes';
import { INLINE_ARTIFACT_MAP, openCardTarget } from '../charts/InlineArtifactCards';
import { PILL_ROW_CLASS, SENT_COLUMN_CLASS } from '../charts/pillArtifacts';
import type { OpenFileHandler } from '../../utils/fileLocation';
import UserQuestionCard from '../UserQuestionCard';
import CreateWorkspaceCard from '../CreateWorkspaceCard';
import { WorkspaceCreatedSlip } from './WorkspaceCreatedSlip';
import { AgentMessageSlip } from '../agentMessages/AgentMessageSlip';
import { AgentMessageGroup } from '../agentMessages/AgentMessageGroup';
import StartQuestionCard from '../StartQuestionCard';
import SecretaryConfirmCard from '../SecretaryConfirmCard';
import CreditPauseCard from '../CreditPauseCard';
import ToolApprovalCard from '../ToolApprovalCard';
import PastPlanCard from '../PastPlanCard';
import WorkflowRunCard from '../WorkflowRunCard';
import SubagentRun, { type SubagentRunMember } from './SubagentRun';
import AnalystHandoffRun, { type AnalystHandoffMember } from './AnalystHandoffRun';
import { ArtifactCommentReplyLines, type CommentReplyMember } from '../artifactComments/ArtifactCommentReplyLine';
import { WORKFLOW_TASK_TYPE } from '../../session/subagents/workflowRunState';
import { SubagentStopNotices } from '../SubagentStopNotice';
import type { CreditPauseState, AnalystProposalState, SubagentTaskRecord, ToolApprovalState } from '@/types/chat';
import TextMessageContent from '../TextMessageContent';
import { BotReplyBubble } from '../bots/BotReplyBubble';
import { BOT_CAP, BotCardFrame } from '../bots/botDeliverables';
import { visibleParagraphPrefix } from '@/lib/paragraphGate';
import { TranscriptDisplayContext, useBotChatMode, useTranscriptDisplay } from '@/lib/transcriptDisplay';
import WidgetBlock from '../viewers/WidgetBlock';
import type { HtmlWidgetData } from '../../hooks/utils/types';
import { renderNotification } from './notices';
import { normalizeSubagentText } from './normalizeSubagentText';
import StructuredResultBlock from './StructuredResultBlock';
import { parseStructuredResult } from '../../utils/structuredResult';
import { useMessageActions } from './MessageActionsContext';
import { FoldPanel } from './FoldPanel';
import { Disclosure } from '@/components/ui/Disclosure';
import { SaidQuote } from './SaidQuote';
import { CardArrivals, type ArrivingCard } from './CardArrivals';
import { CardBoundary, CardFallbackRow } from './CardBoundary';
import { useMotionSafe } from '@/lib/reducedMotion';
import { isPageUnseen } from '@/lib/pageVisibility';
import { DURATION } from '@/lib/motion';
import { playEntrance } from './transcriptMotion';
import { BOT_SAY_CPS, BOT_SAY_DRAIN_SECONDS, BOT_SAY_ROOM_MS, BOT_SAY_WHOLE_CHARS } from './liveZoneTiming';
import { useProseReport } from './proseTyping';
import { usePacedText } from './usePacedText';
import { refreshProjection, blockFolds as foldsBlock, blockVisible, replyStartKey, streamingTextBlockIndex, type ContentProjection } from './contentProjection';
import { EMPTY_OBJ } from './types';
import { packBlockKind } from './blockKinds';
import type { FoldState, SubagentInfo, ToolCallProcessRecord } from './types';
import type {
  ConversationMessageRenderBlock,
  CreateWorkspaceRenderBlock,
  CreditPauseRenderBlock,
  HtmlWidgetRenderBlock,
  NotificationRenderBlock,
  PastPlanRenderBlock,
  AnalystRenderBlock,
  RenderBlock,
  SecretaryActionRenderBlock,
  StartQuestionRenderBlock,
  SubagentTaskRenderBlock,
  TextRenderBlock,
  ToolApprovalRenderBlock,
  UserQuestionRenderBlock,
} from './buildRenderBlocks';
import { toolActivity } from './buildRenderBlocks';

// --- MessageContentSegments ---

interface MessageContentSegmentsProps {
  /** The message's blocks as the list projected them, in the scope it drew
   *  them in (`projectMessageContent`). */
  contentProjection: ContentProjection;
  toolCallProcesses: Record<string, ToolCallProcessRecord>;
  subagentTasks: Record<string, SubagentTaskRecord>;
  userQuestions?: Record<string, Record<string, unknown>>;
  workspaceProposals?: Record<string, Record<string, unknown>>;
  questionProposals?: Record<string, Record<string, unknown>>;
  isStreaming?: boolean;
  /** How much of the turn this bubble draws; `unfolded` is the full transcript. */
  fold?: FoldState;
  /** The last visible bubble of its backend turn. */
  isTurnTail?: boolean;
  /** The bubble closes a reply (`computeReplyEnds`), so a fold keeps its last
   *  text: the turn's tail, or the last bubble before a steer. */
  endsReply?: boolean;
  readOnly?: boolean;
  /** A shared workspace's turn another member sent: its questions and
   *  approvals are theirs to answer, so they draw without actions. */
  othersPause?: boolean;
  analystProposals?: Record<string, AnalystProposalState>;
  secretaryActionProposals?: Record<string, Record<string, unknown>>;
  creditPauses?: Record<string, CreditPauseState>;
  toolApprovals?: Record<string, ToolApprovalState>;
  htmlWidgetProcesses?: Record<string, HtmlWidgetData>;
  dispatcherContext?: { threadId: string; workspaceId: string } | null;
  /** The message these are, under which its prose reports its typing. */
  messageId?: string;
  /** The thread that holds this turn's task runs when it is another thread's:
   *  a turn a fork borrowed, whose task cards open there. */
  taskThreadId?: string | null;
}

interface TextBlockProps {
  block: TextRenderBlock;
  isStreaming: boolean;
  isSubagentView: boolean;
  /** Where a turn-end landing puts the viewport top (`replyStartKey`). */
  isReplyStart: boolean;
  /** The text stands as the reply rather than as working: in a bot's
   *  conversation that draws it in a bubble, unless the reply posted
   *  messages, which are the bubbles then. */
  isReply: boolean;
  onOpenFile?: OpenFileHandler;
  onRevealed?: (key: string, done: boolean) => void;
  messageId?: string;
}

/** Blocks that wait for the prose above them to finish typing.
 *
 *  Everything here is non-interactive. A HITL card is not, and is deliberately
 *  absent: an approval the reader is waiting on must not be held behind a
 *  paragraph. `notification` belongs here even though a fallback is urgent,
 *  because urgency is already served elsewhere. The `ModelStatus` pill above
 *  the composer announces a retry or a fallback while it is happening; this
 *  block is the durable record of it, and a record printed above the sentence
 *  it follows reads as though the switch happened a sentence earlier than it
 *  did. Nothing is held past the turn either: the hold only applies while the
 *  message streams, so a settle or an error releases it. */
const HOLDS_FOR_PROSE = new Set<RenderBlock['type']>([
  'activity', 'subagent_task', 'html_widget', 'compact_artifact', 'notification', 'agent_message',
]);

/** Whether a block waits for the prose above it: a pack's kind says for its own. */
function holdsForProse(block: RenderBlock): boolean {
  return block.type === 'pack' ? packBlockKind(block.kind)?.holdsForProse === true : HOLDS_FOR_PROSE.has(block.type);
}

type RunKind = 'pill' | 'line' | 'subagent' | 'analyst' | 'message';

/** Kinds whose run reads past what the fold has closed, so sends with only
 *  hidden working between them read as one batch in a collapsed turn. The
 *  closed blocks keep their places just ahead of the run, so opening the turn
 *  parts it again. */
const READS_PAST_FOLDED = new Set<RunKind>(['message']);

/** Whitespace between two blocks, such as the "\n\n" a model writes between
 *  two tool calls. It draws nothing, so it is treated as nothing: it neither
 *  renders nor parts the blocks on either side of it. */
function isBlankText(block: RenderBlock): boolean {
  return block.type === 'text' && !((block as TextRenderBlock).segment.content ?? '').trim();
}

function TextBlock({ block, isStreaming, isSubagentView, isReplyStart, isReply, onOpenFile, onRevealed, messageId }: TextBlockProps): React.ReactElement | null {
  // Told twice: the message holds what follows this block for it, and the
  // list holds the turn running while it types (see ProseTyping).
  const reportTyping = useProseReport(messageId, block.key);
  const report = useCallback((done: boolean) => {
    onRevealed?.(block.key, done);
    reportTyping(done);
  }, [onRevealed, block.key, reportTyping]);
  const { streamingMode } = useTranscriptDisplay();
  const { bot } = useBotChatMode();
  const raw = block.segment.content ?? '';
  // A schema-constrained subagent answers with one JSON object, which the
  // transcript would otherwise show as a raw dump. Mid-stream text is excluded
  // because a partial answer can parse as valid JSON and then change shape.
  const structured = useMemo(
    () =>
      isSubagentView && !isStreaming
        ? parseStructuredResult(raw)
        : null,
    [isSubagentView, isStreaming, raw]
  );
  const textContent = isSubagentView && !structured ? normalizeSubagentText(raw) : raw;
  const textEl = structured ? (
    <StructuredResultBlock result={structured} onOpenFile={onOpenFile} />
  ) : (
    <TextMessageContent
      content={textContent}
      isStreaming={isStreaming}
      onOpenFile={onOpenFile}
      onRevealed={report}
      linkHandles
    />
  );
  // A structured result lands whole. Reported when the prose would be.
  useLayoutEffect(() => { if (structured) report(true); }, [structured, report]);
  // What will actually be painted, which is not the same as what has arrived:
  // paragraph mode holds the sentence being written and renders nothing until
  // the first boundary lands. The wrapper keys on this rather than on the raw
  // content, so it is never left standing around an empty child.
  const rendersNow = !!textContent
    && (!isStreaming || streamingMode === 'token' || visibleParagraphPrefix(textContent) !== '');
  // A bot's conversation puts its words in bubbles. The bubble stays mounted while it has nothing to show yet, so the
  // text inside it never remounts when its first paragraph lands.
  const body = bot && isReply
    ? <BotReplyBubble hidden={!rendersNow}>{textEl}</BotReplyBubble>
    : textEl;
  // An empty block has no line to land on; the landing falls back to the bubble.
  return isReplyStart && rendersNow ? <div data-reply-start="">{body}</div> : body;
}

/** A Markdown table's delimiter row (`| --- | :-: |`, or one column's
 *  `| --- |`), in a quote too (`> | --- |`). A pipe is required, so a
 *  thematic break (`---`) is none. */
export const TABLE_RULE = /^(?=[^\n]*\|)\s*(?:>\s*)*\|?\s*:?-+:?\s*(\|\s*:?-+:?\s*)*\|?\s*$/m;

const BOT_SAY_PACE = { baseCps: BOT_SAY_CPS, drainSeconds: BOT_SAY_DRAIN_SECONDS, delayMs: BOT_SAY_ROOM_MS };

/**
 * One of a bot's messages. It reports its typing as prose does, so what comes
 * after it waits for it, and the turn reads as running while it types.
 *
 * A message mostly arrives whole (a model tends to write the call's
 * arguments in one go), so it is not typed into a growing bubble: its room
 * opens to the height it will have (`Disclosure appear`), the outline fades
 * in, and its words fade in, in order, over a full-size copy held unseen
 * beneath them, so the bubble never changes size while they appear. One
 * written a piece at a time comes in the same way, its room following what
 * has arrived. One already long, or holding a table, when it mounts fades in
 * whole. One that mounts settled (history, a reload, a hidden tab, reduced
 * motion) shows at once.
 */
function SaidBlock({ block, onOpenFile, onRevealed, messageId }: {
  block: ConversationMessageRenderBlock;
  onOpenFile?: OpenFileHandler;
  onRevealed?: (key: string, done: boolean) => void;
  messageId?: string;
}): React.ReactElement {
  const reportTyping = useProseReport(messageId, block.key);
  const { bot } = useBotChatMode();
  const motionSafe = useMotionSafe();
  // Fixed at mount: whether this message arrives in front of the reader, and
  // if so whether it is long or tabular enough to fade in whole.
  const [arriving] = useState(() => bot && block.live && motionSafe && !isPageUnseen());
  const [whole] = useState(() => block.text.length > BOT_SAY_WHOLE_CHARS || TABLE_RULE.test(block.text));
  const released = usePacedText(block.text, arriving && !whole, BOT_SAY_PACE);
  const paced = released.length < block.text.length;
  // In view once its room has opened and its outline faded in (the entrance
  // below).
  const [entered, setEntered] = useState(!arriving);
  useEffect(() => {
    if (entered) return undefined;
    const timer = setTimeout(() => setEntered(true), BOT_SAY_ROOM_MS + DURATION.quick * 1000);
    return () => clearTimeout(timer);
  }, [entered]);
  // Shown only once all of it is released and it is in view: an empty
  // prefix reads as revealed to the text below, and would let what follows
  // overtake the message.
  const report = useCallback((done: boolean) => {
    const shown = done && !paced && entered;
    onRevealed?.(block.key, shown);
    reportTyping(shown);
  }, [onRevealed, block.key, reportTyping, paced, entered]);
  // The words fading in sit over the full copy until the last of them has
  // landed and faded, then the words go and the full copy, shown, stays: the
  // same text in the same place, so the hand-over shows nothing. Not before
  // the message has stopped arriving, or the words would catch up, hand over,
  // and leave the rest to the reply delivery preference.
  const [fadedIn, setFadedIn] = useState(false);
  const [settled, setSettled] = useState(!arriving || whole);
  const reportFading = useCallback((done: boolean) => {
    report(done);
    if (done && !paced && !block.writing) setFadedIn(true);
  }, [report, paced, block.writing]);
  // A selection the reader is making in the words would go with them: the
  // hand-over waits until it is let go.
  const words = useRef<HTMLDivElement>(null);
  useEffect(() => {
    if (!fadedIn || settled) return undefined;
    const holding = () => {
      const selection = window.getSelection();
      const el = words.current;
      return !!el && !!selection && !selection.isCollapsed && (el.contains(selection.anchorNode) || el.contains(selection.focusNode));
    };
    const settle = () => {
      if (holding()) document.addEventListener('selectionchange', settle, { once: true });
      else setSettled(true);
    };
    const timer = setTimeout(settle, DURATION.reveal * 1000);
    return () => {
      clearTimeout(timer);
      document.removeEventListener('selectionchange', settle);
    };
  }, [fadedIn, settled]);
  // The outline (and a message shown whole, its words) fades in once its room
  // has opened.
  const entering = useRef<HTMLDivElement>(null);
  // Its words come in one by one whatever the reply delivery preference: that
  // preference is for text that streams, and a message's arrives whole.
  const display = useTranscriptDisplay();
  const wordByWord = useMemo(() => (display.streamingMode === 'token' ? display : { ...display, streamingMode: 'token' as const }), [display]);
  useLayoutEffect(() => {
    if (!arriving || !entering.current) return undefined;
    return playEntrance(entering.current, 0, BOT_SAY_ROOM_MS / 1000);
  }, [arriving]);

  // A quote lands with the call's result, over a message already drawn, so it
  // unfolds as any block of the transcript does; one there from the start
  // (a replay) is simply drawn. The flex row keeps the line to its words.
  const quote = (
    <Disclosure open={!!block.quote}>
      {block.quote && <div className="flex min-w-0"><SaidQuote quote={block.quote} /></div>}
    </Disclosure>
  );
  if (!bot) {
    // Drawn as prose where the thread is no longer a bot's conversation (a
    // fork of one), so what the person read stays in place.
    return (
      <div data-said={block.key}>
        {quote}
        <div><TextMessageContent content={block.text} isStreaming={block.writing} onOpenFile={onOpenFile} onRevealed={report} linkHandles /></div>
      </div>
    );
  }
  const full = (
    <TextMessageContent
      content={block.text}
      isStreaming={settled && block.writing}
      // A whole message fades in all at once, and reduced motion shows one
      // at once; a typewriter inside either would hold its last word back.
      animate={!whole && motionSafe}
      onOpenFile={onOpenFile}
      onRevealed={settled ? report : undefined}
      linkHandles
    />
  );
  // One that arrives keeps one shape for its life, so the full copy is the
  // same tree from its first frame to its last.
  const said = arriving ? (
    <div className="bot-said-stage">
      <div className={settled ? undefined : 'bot-said-full'} aria-hidden={settled ? undefined : true}>{full}</div>
      {!settled && (
        <div ref={words} className="bot-said-words">
          <TextMessageContent content={released} isStreaming={block.writing || paced} onOpenFile={onOpenFile} onRevealed={reportFading} linkHandles />
        </div>
      )}
    </div>
  ) : full;
  const bubble = (
    <TranscriptDisplayContext value={wordByWord}>
      <BotReplyBubble hidden={!block.text}>{said}</BotReplyBubble>
    </TranscriptDisplayContext>
  );
  return (
    <div data-said={block.key}>
      {quote}
      {arriving ? (
        <Disclosure open appear>
          <div ref={entering}>{bubble}</div>
        </Disclosure>
      ) : bubble}
    </div>
  );
}

/** Blocks that ask the person something. A bot's chat frames each at a
 *  bubble's width (`BotCardFrame`); every other transcript draws the card
 *  as it is. An approval frames itself, since only its card knows whether a
 *  pack draws it in a box of its own. */
const ASKS_PERSON: ReadonlySet<RenderBlock['type']> = new Set<RenderBlock['type']>([
  'user_question', 'create_workspace', 'start_question', 'delete_workspace', 'stop_workspace', 'delete_thread',
  'credit_pause',
]);


export const MessageContentSegments = memo(function MessageContentSegments({ contentProjection, toolCallProcesses, subagentTasks, userQuestions = EMPTY_OBJ, workspaceProposals = EMPTY_OBJ, questionProposals = EMPTY_OBJ, isStreaming, fold = 'unfolded', isTurnTail = false, endsReply = isTurnTail, readOnly = false, othersPause = false, analystProposals = EMPTY_OBJ, secretaryActionProposals = EMPTY_OBJ, creditPauses = EMPTY_OBJ, toolApprovals = EMPTY_OBJ, htmlWidgetProcesses = EMPTY_OBJ, dispatcherContext, messageId, taskThreadId = null }: MessageContentSegmentsProps): React.ReactElement {
  const { turnDisplay } = useTranscriptDisplay();
  // A bot's chat keeps the turn's work shut while it runs and after.
  const { bot } = useBotChatMode();
  // A tool's card in a bot's chat keeps to a bubble's cap, as what else the
  // bot hands over does (`BOT_CAP`).
  const cardWidth = bot ? BOT_CAP : undefined;
  const motionSafe = useMotionSafe();
  const {
    onOpenSubagentTask: openSubagentTask, onOpenFile, onToolCallDetailClick, onOpenPackTab,
    onAnswerQuestion, onSkipQuestion,
    onApproveCreateWorkspace, onRejectCreateWorkspace,
    onApproveStartQuestion, onRejectStartQuestion,
    onApproveAnalyst, onRejectAnalyst,
    onApproveSecretaryAction, onRejectSecretaryAction,
    onResumeCreditPause,
    onApproveToolCall, onRejectToolCall,
    widgetPrompts,
  } = useMessageActions();
  const onOpenSubagentTask = useMemo(
    () => (openSubagentTask && taskThreadId
      ? (info: SubagentInfo) => openSubagentTask(info, taskThreadId)
      : openSubagentTask),
    [openSubagentTask, taskThreadId],
  );

  // Stable, because `ActivityBlock` is memoized and its other props survive a
  // render that only advanced the typewriter. A fresh closure here would hand
  // it a new identity on every streamed token and re-render every tool row.
  // An activity row's id is its tool call id (see `toolActivity`).
  const onActivityToolClick = useCallback(
    (item: ActivityItem) => onToolCallDetailClick?.(item.id),
    [onToolCallDetailClick],
  );

  // The clock live exposure is measured against. A recently completed row
  // stays live for a minimum exposure and then settles on its own, with no
  // stream event to re-render for it, so a timer advances this clock when the
  // next row is due. It is state rather than a `Date.now()` inside the build:
  // a cached computation only reruns for inputs it can see.
  const [now, setNow] = useState(Date.now);
  // `resuming` still counts: the request is in flight and no run has opened,
  // so the tasks really are stopped until admission answers.
  const creditPausePending = useMemo(
    () => Object.values(creditPauses).some((p) => p.status !== 'resumed'),
    [creditPauses],
  );

  const projection = useMemo(() => refreshProjection(contentProjection, now), [contentProjection, now]);
  const { blocks: renderBlocks, preparingToolCall, nextExpiry } = projection;
  // Where it was drawn, as the list projected it.
  const { isSubagentView = false, root } = projection.input;

  useEffect(() => {
    if (nextExpiry === null) return;
    const timer = setTimeout(() => setNow(Date.now()), Math.max(0, nextExpiry - Date.now()) + 50);
    return () => clearTimeout(timer);
    // `now` too: a tick that left the same row due retries rather than stops.
  }, [nextExpiry, now]);

  // Which prose blocks are fully on screen. The typewriter trails the stream,
  // and a tool call lands the moment the model turns to it, right after the
  // last token of the prose it follows: mounted at once, its row would sit
  // under a paragraph still being typed, and the reader sees the tools land
  // before the words. So an activity block waits for the prose above it to
  // catch up, and prose with an activity block after it is finished, so it
  // types its tail out in the finish window rather than at reading pace.
  const [revealed, setRevealed] = useState<Record<string, boolean>>({});
  const onRevealed = useCallback((key: string, done: boolean) => {
    setRevealed((prev) => (prev[key] === done ? prev : { ...prev, [key]: done }));
  }, []);

  let lastActivityBlockIdx = -1;
  // Task ids in this message, for the stop notices rendered after the prose.
  const taskSubagentIds: string[] = [];
  for (let i = 0; i < renderBlocks.length; i++) {
    const b = renderBlocks[i];
    if (b.type === 'subagent_task') {
      const id = b.segment.subagentId;
      if (id) taskSubagentIds.push(id);
    }
    if (b.type === 'activity') lastActivityBlockIdx = i;
  }
  const streamingTextIdx = isStreaming ? streamingTextBlockIndex(renderBlocks) : -1;

  // Blocks that wait for the prose above them to catch up. They all narrate
  // work the prose introduces, so drawing one over a paragraph the gate is
  // still holding shows the reader the result before the sentence announcing
  // it. The wait carries forward until the next text block, so a card between
  // two of them does not let the row after it through.
  //
  // HITL cards are deliberately not in this set. Their turn is interrupted
  // waiting on the reader, so holding the control they have to answer behind a
  // typewriter would leave the turn waiting on the reader and the reader
  // waiting on the turn.
  const blockIsVisible = renderBlocks.map((block) => blockVisible(projection, block, fold, endsReply));
  const heldForProse: boolean[] = new Array(renderBlocks.length).fill(false);
  if (isStreaming) {
    let waiting = false;
    for (let i = 0; i < renderBlocks.length; i++) {
      const b = renderBlocks[i];
      if (isBlankText(b)) continue;
      // Unreported holds too. A text block reports from a layout effect of
      // the commit that first draws it, and reading the silence before it as
      // "revealed" mounted the card beneath it only to take it away again.
      // The report lands before that commit paints, so the wait costs nothing.
      // A text the fold keeps shut never draws, so it never reports and
      // holds nothing; a bot's message holds what follows it as prose does.
      if (b.type === 'text' || b.type === 'conversation_message') waiting = blockIsVisible[i] && revealed[b.key] !== true;
      else heldForProse[i] = waiting && holdsForProse(b);
    }
  }

  // Whether this viewer answers the turn's pauses: never on a read-only
  // surface, nor on another member's turn, whose cards draw without actions.
  const answers = !readOnly && !othersPause;
  const proposalOf = (block: AnalystRenderBlock): AnalystProposalState | undefined =>
    block.proposal ?? analystProposals[block.segment.proposalId!];

  /** Blocks drawn as one row or group with their like neighbours. */
  const runKind = (block: RenderBlock): RunKind | null => {
    if (block.type === 'compact_artifact') {
      const kind = block.card?.kind;
      return kind === 'pill' || kind === 'line' ? kind : null;
    }
    if (block.type === 'subagent_task') {
      const id = block.segment.subagentId;
      // A workflow run has a card of its own and breaks a run of spawns.
      return id && subagentTasks[id]?.type !== WORKFLOW_TASK_TYPE ? 'subagent' : null;
    }
    if (block.type === 'delegate_to_analyst') return !readOnly && proposalOf(block) ? 'analyst' : null;
    if (block.type === 'agent_message') return 'message';
    return null;
  };

  const replyStart = replyStartKey(projection, fold, endsReply);
  const blockFolds = renderBlocks.map((block) => foldsBlock(projection, block, fold, endsReply, bot));

  // A lookup's card draws one box with the lookup card of its type above it:
  // a series of quotes or charts reads as one, but a search under a chart
  // would read as part of it. Each stays a block of its own, keyed by itself,
  // so a call landing ahead of a card already drawn moves that card rather
  // than drawing it again, cutting its arrival short. Blank text between the
  // two parts nothing; a block held for the prose, or folding or showing
  // apart from its neighbour, does.
  const lookupType = renderBlocks.map((block) => (block.type === 'compact_artifact' && block.card?.kind === 'call'
    && projection.roles.get(block.key) === 'process' ? block.card.type : null));
  const joinsAbove: boolean[] = new Array(renderBlocks.length).fill(false);
  for (let i = 0, above = -1; i < renderBlocks.length; i++) {
    if (isBlankText(renderBlocks[i])) continue;
    joinsAbove[i] = above >= 0 && lookupType[i] !== null && lookupType[i] === lookupType[above]
      && !heldForProse[i] && !heldForProse[above]
      && blockFolds[i] === blockFolds[above] && blockIsVisible[i] === blockIsVisible[above];
    above = i;
  }

  // What the message draws, in order: one element per block, except that a
  // run of consecutive blocks of one kind (pills, reply lines, subagent
  // spawns, analyst hand-offs) sharing a fold and visibility state is gathered
  // into one element.
  const drawn: Array<{ kind: RunKind | null; members: number[] }> = [];
  const foldedShut = (j: number) => blockFolds[j] && !blockIsVisible[j];
  for (let i = 0; i < renderBlocks.length; i++) {
    if (heldForProse[i] || isBlankText(renderBlocks[i])) continue;
    const kind = runKind(renderBlocks[i]);
    const members = [i];
    const passed: number[] = [];
    for (let j = i + 1; kind && j < renderBlocks.length; j++) {
      if (isBlankText(renderBlocks[j])) continue;
      if (READS_PAST_FOLDED.has(kind) && blockIsVisible[i] && foldedShut(j) && !heldForProse[j]) { passed.push(j); continue; }
      if (
        runKind(renderBlocks[j]) !== kind
        || heldForProse[j]
        || blockFolds[j] !== blockFolds[i]
        || blockIsVisible[j] !== blockIsVisible[i]
      ) break;
      members.push(j);
    }
    // What the run read past and did not end on keeps its own place, ahead of it.
    const last = members[members.length - 1];
    for (const j of passed) if (j < last) drawn.push({ kind: null, members: [j] });
    drawn.push({ kind, members });
    i = last;
  }

  // The cards a row can hand its place to as its call lands: a call's own
  // card, and a run of reply lines, in the place of its first reply's row. A
  // reply joining a line already drawn changes that line's sentence instead,
  // and its row leaves as rows leave, or, as its block's only item, its
  // block's space closes into the line (CardArrivals, `joins`).
  const arrivingCards: ArrivingCard[] = [];
  for (const { kind, members } of drawn) {
    const [first] = members;
    const block = renderBlocks[first];
    if (!blockIsVisible[first] || block.type !== 'compact_artifact') continue;
    if (kind === 'line' || (kind === null && block.card?.kind === 'call')) {
      const joins = kind === 'line'
        ? members.slice(1).flatMap((idx) => {
          const member = renderBlocks[idx];
          return member.type === 'compact_artifact'
            ? [{ call: member.toolCallId, settledAt: member.proc._settledAt as number | undefined }]
            : [];
        })
        : undefined;
      arrivingCards.push({ key: block.key, call: block.toolCallId, settledAt: block.proc._settledAt as number | undefined, joins });
    }
  }

  // A card asking the person something, framed here for every kind but an
  // approval.
  const renderBlock = (block: RenderBlock, blockIdx: number): React.ReactElement | null => {
    const content = renderBlockBody(block, blockIdx);
    if (!bot || !content || !ASKS_PERSON.has(block.type)) return content;
    return <BotCardFrame key={block.key}>{content}</BotCardFrame>;
  };

  const renderBlockBody = (block: RenderBlock, blockIdx: number): React.ReactElement | null => {

        if (block.type === 'activity') {
          return (
            <ActivityBlock
              key={block.key}
              items={block.items}
              preparingToolCall={blockIdx === lastActivityBlockIdx ? preparingToolCall : null}
              isStreaming={isStreaming ?? false}
              /* One status line per turn: the newest activity of a running
                 turn holds it, so it moves to a later block when one opens.
                 The turn's liveness, not the stream's, which drops between
                 model calls and would take the line away in every gap. */
              holdsLine={fold === 'live' && isTurnTail && blockIdx === lastActivityBlockIdx}
              presentation={fold === 'unfolded' ? 'inline' : fold === 'expanded' ? 'expanded' : 'folded'}
              /* Verbose: a thought still streaming shows its text; settled, it
                 folds like any other. The preference reaches no further. */
              liveReasoningOpen={turnDisplay === 'verbose'}
              onToolCallClick={onToolCallDetailClick ? onActivityToolClick : undefined}
              onOpenFile={onOpenFile}
              onOpenPackTab={onOpenPackTab}
            />
          );
        }

        if (block.type === 'compact_artifact') {
          const { artifact, card, toolCallId } = block;
          if (!card) return null;
          const Card = INLINE_ARTIFACT_MAP[card.type];
          return (
            <div
              key={block.key}
              data-card-arrival={card.kind === 'call' ? block.key : undefined}
              data-card-join={joinsAbove[blockIdx] ? '' : undefined}
              className={cardWidth}
            >
              <CardBoundary
                resetKey={toolCallId}
                fallback={(
                  <CardFallbackRow
                    item={toolActivity(block.proc, toolCallId, block.proc.isFailed ? 'failed' : 'completed', root)}
                    onClick={() => onToolCallDetailClick?.(toolCallId)}
                  />
                )}
              >
                <Card
                  artifact={artifact}
                  toolArgs={block.proc.toolCall?.args}
                  onClick={() => openCardTarget(artifact, onOpenPackTab, () => onToolCallDetailClick?.(toolCallId))}
                />
              </CardBoundary>
            </div>
          );
        }

        if (block.type === 'pack') {
          const Block = packBlockKind(block.kind)?.Block;
          return Block ? (
            <div key={block.key} className={cardWidth}>
              <Block card={block.card} />
            </div>
          ) : null;
        }

        if (block.type === 'notification') {
          return <React.Fragment key={block.key}>{renderNotification((block as NotificationRenderBlock).segment)}</React.Fragment>;
        }

        if (block.type === 'agent_message') {
          const callId = block.proc.toolCall?.id;
          return (
            <AgentMessageSlip
              key={block.key}
              proc={block.proc}
              readOnly={readOnly}
              isStreaming={isStreaming}
              onOpenDetail={onToolCallDetailClick && callId ? () => onToolCallDetailClick(callId) : undefined}
            />
          );
        }

        if (block.type === 'conversation_message') {
          return (
            <SaidBlock
              key={block.key}
              block={block as ConversationMessageRenderBlock}
              onOpenFile={onOpenFile}
              onRevealed={onRevealed}
              messageId={messageId}
            />
          );
        }

        if (block.type === 'text') {
          return (
            <TextBlock
              key={block.key}
              block={block as TextRenderBlock}
              isStreaming={blockIdx === streamingTextIdx}
              isReplyStart={block.key === replyStart}
              isReply={projection.roles.get(block.key) === 'text'}
              isSubagentView={isSubagentView}
              onOpenFile={onOpenFile}
              onRevealed={onRevealed}
              messageId={messageId}
            />
          );
        }

        if (block.type === 'html_widget') {
          const { widgetId, preview } = block as HtmlWidgetRenderBlock;
          const widget = htmlWidgetProcesses[widgetId];
          if (!widget && !preview) return null;
          return (
            // Keep the widget's own margins inside a stable transcript block.
            // Otherwise the list's gap overrides them until the preceding fold hides,
            // then restores them in one frame at the end of the animation.
            // One element from the first streamed argument to the finished
            // widget: the block keeps its key, so the preview hands over in place.
            <div key={block.key} className="flow-root">
              <WidgetBlock widget={widget} preview={preview} widgetId={widgetId} prompts={widgetPrompts} />
            </div>
          );
        }

        // A workflow run; a subagent spawn is drawn by its run below.
        if (block.type === 'subagent_task') {
          const subId = (block as SubagentTaskRenderBlock).segment.subagentId!;
          const task = subagentTasks[subId];
          // Absent while the card is still being derived.
          if (!task) return null;
          const launchFailed = task.status === 'error' && !!task.launchFailed;
          return (
            <WorkflowRunCard
              key={block.key}
              subagentId={subId}
              description={task.description}
              status={task.status}
              launchReply={task.result}
              launchFailed={launchFailed}
              // A launch that never ran has nothing to open: opening it would
              // mint a tab for a run that does not exist.
              onOpen={readOnly || launchFailed ? undefined : onOpenSubagentTask}
            />
          );
        }

        if (block.type === 'user_question') {
          const qd = userQuestions[(block as UserQuestionRenderBlock).segment.questionId!];
          if (!qd) return null;
          return (
            <UserQuestionCard
              key={block.key}
              questionData={qd as any} // TODO: type properly, QuestionData not exported
              onAnswer={answers ? (answer: string) => onAnswerQuestion!(answer, (block as UserQuestionRenderBlock).segment.questionId!, qd.interruptId as string) : undefined}
              onSkip={answers ? () => onSkipQuestion!((block as UserQuestionRenderBlock).segment.questionId!, qd.interruptId as string) : undefined}
            />
          );
        }

        if (block.type === 'create_workspace') {
          if (readOnly) return null;
          const made = (block as CreateWorkspaceRenderBlock).proposal;
          // Made without a card in the chat: the workspace, on a line of its own.
          if (made && made.workspace_name) {
            return (
              <WorkspaceCreatedSlip
                key={block.key}
                name={String(made.workspace_name ?? '')}
                workspaceId={typeof made.workspace_id === 'string' ? made.workspace_id : undefined}
                description={typeof made.workspace_description === 'string' ? made.workspace_description : undefined}
              />
            );
          }
          const wd = made ?? workspaceProposals[(block as CreateWorkspaceRenderBlock).segment.proposalId!];
          if (!wd) return null;
          return (
            <CreateWorkspaceCard
              key={block.key}
              proposalData={wd as any} // TODO: type properly, ProposalData not exported
              onApprove={answers && onApproveCreateWorkspace ? () => onApproveCreateWorkspace(wd) : undefined}
              onReject={answers && onRejectCreateWorkspace ? () => onRejectCreateWorkspace(wd) : undefined}
            />
          );
        }

        if (block.type === 'start_question') {
          if (readOnly) return null;
          const sqd = questionProposals[(block as StartQuestionRenderBlock).segment.proposalId!];
          if (!sqd) return null;
          return (
            <StartQuestionCard
              key={block.key}
              proposalData={sqd as any} // TODO: type properly, ProposalData not exported
              onApprove={answers && onApproveStartQuestion ? () => onApproveStartQuestion(sqd) : undefined}
              onReject={answers && onRejectStartQuestion ? () => onRejectStartQuestion(sqd) : undefined}
            />
          );
        }

        if (block.type === 'delete_workspace' || block.type === 'stop_workspace' || block.type === 'delete_thread') {
          if (readOnly) return null;
          const sad = secretaryActionProposals[(block as SecretaryActionRenderBlock).segment.proposalId!];
          if (!sad) return null;
          return (
            <SecretaryConfirmCard
              key={block.key}
              proposalData={sad as any}
              onApprove={answers && onApproveSecretaryAction ? () => onApproveSecretaryAction(sad) : undefined}
              onReject={answers && onRejectSecretaryAction ? () => onRejectSecretaryAction(sad) : undefined}
            />
          );
        }

        if (block.type === 'credit_pause') {
          const pauseId = (block as CreditPauseRenderBlock).segment.proposalId!;
          const cpd = creditPauses[pauseId];
          if (!cpd) return null;
          // Renders even read-only in this app (it explains why the turn
          // stopped); only the resume affordance needs an interactive host.
          // Shared transcripts are a different reader and never reach here:
          // SharedChatView projects no interrupt cards, so a pause never
          // lands in a link anyone can open.
          return (
            <CreditPauseCard
              key={block.key}
              pauseData={cpd}
              onResume={answers && onResumeCreditPause ? () => onResumeCreditPause(pauseId, cpd.interruptId) : undefined}
            />
          );
        }

        if (block.type === 'tool_approval') {
          const approvalId = (block as ToolApprovalRenderBlock).segment.proposalId!;
          const ta = toolApprovals[approvalId];
          if (!ta) return null;
          const interruptId = ta.interruptId;
          const position = { index: ta.actionIndex, count: ta.actionCount };
          const attemptId = ta.attemptId;
          // The window between the click and the tool's answer. An order card
          // holds its shape across it rather than settling on a verdict no
          // receipt has confirmed yet, and this is the only place that can
          // tell: the join is the tool call the interrupt named. `isInProgress`
          // rather than the stream's own flag, which is false while a turn sits
          // on its interrupt; a replayed call is reconstructed as complete, so
          // a turn killed before its result settles rather than waiting forever.
          const approvedCall = ta.toolCallId ? toolCallProcesses[ta.toolCallId] : undefined;
          const resultPending = !!approvedCall?.isInProgress && !approvedCall?.toolCallResult;
          // The same join read the other way. A call history rebuilt as
          // complete with no result will never get one, so the card has no
          // receipt to defer to and the ledger is the only record of what the
          // brokerage did. Absent the call entirely, nothing here can tell.
          const resultLost = !!approvedCall && !approvedCall.isInProgress && !approvedCall.toolCallResult;
          return (
            <ToolApprovalCard
              key={block.key}
              data={ta}
              resultPending={resultPending}
              resultLost={resultLost}
              onApprove={answers && onApproveToolCall && interruptId ? (terms) => onApproveToolCall(approvalId, interruptId, position, attemptId, terms) : undefined}
              onReject={answers && onRejectToolCall && interruptId ? (message?: string) => onRejectToolCall(approvalId, interruptId, position, message, attemptId) : undefined}
            />
          );
        }

        if (block.type === 'past_plan') {
          const plan = block as PastPlanRenderBlock;
          return <PastPlanCard key={block.key} description={plan.description} outcome={plan.outcome} />;
        }

        return null;
  };

  // sibling-space-y, not space-y: FoldPanel reads the gap off the top of the
  // block after it, and a folded (hidden) panel must leave none behind.
  return (
    <CardArrivals cards={arrivingCards} live={fold === 'live' || fold === 'quiet' || !!isStreaming} motionSafe={motionSafe} className="sibling-space-y-3">
      {(() => {
        const wrap = (blockIdx: number, content: React.ReactElement) => {
          const key = renderBlocks[blockIdx].key;
          if (blockFolds[blockIdx]) {
            return <FoldPanel key={key} open={blockIsVisible[blockIdx]}>{content}</FoldPanel>;
          }
          return blockIsVisible[blockIdx] ? content : null;
        };
        const out: React.ReactNode[] = [];
        for (const { kind, members: run } of drawn) {
          if (kind) {
            // Keyed by the first member, so a block joining the run later grows
            // it without remounting the ones already there.
            const firstKey = renderBlocks[run[0]].key;
            let content: React.ReactElement | null;
            if (kind === 'subagent') {
              const members: SubagentRunMember[] = run.map((idx) => {
                const subId = (renderBlocks[idx] as SubagentTaskRenderBlock).segment.subagentId!;
                return { subagentId: subId, task: subagentTasks[subId], toolCallProcess: toolCallProcesses[subId] || undefined };
              });
              content = (
                <SubagentRun
                  key={firstKey}
                  members={members}
                  pausing={creditPausePending}
                  onOpen={readOnly ? undefined : onOpenSubagentTask}
                />
              );
            } else if (kind === 'line') {
              const members: CommentReplyMember[] = run.flatMap((idx) => {
                const b = renderBlocks[idx];
                return b.type === 'compact_artifact' && b.card?.kind === 'line'
                  ? [{ key: b.key, reply: b.card.reply, openCall: () => onToolCallDetailClick?.(b.toolCallId) }]
                  : [];
              });
              // The run arrives in its first reply's row's place (CardArrivals).
              content = (
                <div key={firstKey} data-card-arrival={firstKey}>
                  <ArtifactCommentReplyLines members={members} />
                </div>
              );
            } else if (kind === 'analyst') {
              const members: AnalystHandoffMember[] = run.map((idx) => {
                const b = renderBlocks[idx] as AnalystRenderBlock;
                return { key: b.key, proposal: proposalOf(b)!, proposalId: b.segment.proposalId! };
              });
              content = (
                <AnalystHandoffRun
                  key={firstKey}
                  members={members}
                  onApprove={answers ? onApproveAnalyst : undefined}
                  onReject={answers ? onRejectAnalyst : undefined}
                  dispatcherContext={dispatcherContext}
                />
              );
            } else if (kind === 'message' && run.length > 1) {
              content = (
                <AgentMessageGroup
                  key={firstKey}
                  procs={run.flatMap((idx) => { const b = renderBlocks[idx]; return b.type === 'agent_message' ? [b.proc] : []; })}
                  readOnly={readOnly}
                  isStreaming={isStreaming}
                  onOpenDetail={onToolCallDetailClick}
                />
              );
            } else {
              const members = run
                .map((idx) => renderBlock(renderBlocks[idx], idx))
                .filter((c): c is React.ReactElement => c !== null);
              content = members.length === 0 ? null
                : members.length === 1 ? members[0]
                : <div key={`pills-${firstKey}`} data-pill-row className={bot ? SENT_COLUMN_CLASS : PILL_ROW_CLASS}>{members}</div>;
            }
            if (content) out.push(wrap(run[0], content));
            continue;
          }
          const [blockIdx] = run;
          const content = renderBlock(renderBlocks[blockIdx], blockIdx);
          // Missing artifact renderers and pending proposals must not leave a
          // spaced fold shell behind when they have nothing to display.
          if (content === null) continue;
          out.push(wrap(blockIdx, content));
        }
        return out;
      })()}
      {/* At the foot of the message, not beside the card that stopped. The
          agent's closing prose was written before the gate fired and still
          promises a result, so a notice above it is read first and contradicted
          second. Last is where the turn's outcome belongs. It renders nothing
          unless a task here was stopped for credits. */}
      <SubagentStopNotices subagentIds={taskSubagentIds} />
    </CardArrivals>
  );
});
