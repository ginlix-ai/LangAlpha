/**
 * The transcript's action surface, provided once per MessageList host and read
 * by the leaf that actually fires it. Before this, every handler travelled
 * three identical pass-through prop lists (MessageList → MessageBubble →
 * MessageContentSegments) purely to reach a card five levels down.
 *
 * The context value MUST be identity-stable across streamed chunks — each host
 * memoizes one object built from `useStableHandler` wrappers — because
 * MessageBubble and MessageContentSegments are `memo`'d and a fresh value here
 * re-renders every settled bubble on every chunk.
 *
 * Every host provides EXPLICITLY (ChatView, its subagent transcript,
 * MarketChatPanel, and SharedChat's read-only adapter). The empty default is a
 * fallback for isolated renders in tests, not a supported host configuration.
 */
import React from 'react';
import type { FeedbackResult, SubagentInfo } from './types';
import type { ThumbDownFollowUp, ThumbDownFollowUpOutcome } from '../../hooks/useChatFeedback';
import type { AnalystProposalState, ConversationQuote, ToolApprovalPosition } from '@/types/chat';
import type { HandoffOverrides } from '@/types/api';
import type { OpenFileHandler } from '../../utils/fileLocation';
import type { PackTarget } from '../filePanel/types';
import type { ArtifactCommentOpeners } from '../artifactComments/artifactCommentReply';
import type { EditDraftStore } from '../../hooks/utils/editDrafts';
import type { WidgetContextSnapshot } from '@/lib/chatContext/contextSnapshot';
import type { WidgetPrompts } from '../../utils/widgetPrompt';

export interface MessageActions {
  /** Opens a task's transcript. `ownerThreadId` names the thread that holds
   *  the task's runs when it is not this one: a task in a turn a fork
   *  borrowed, which opens there. */
  onOpenSubagentTask?: (info: SubagentInfo, ownerThreadId?: string) => void;
  /** Opens the thread that handed a turn to this one, where the thread's own
   *  back button goes. Only the host knows how that button gets there. */
  onOpenDispatcher?: (threadId: string) => void;
  /** Leaves this view for another thread, or one of its tasks, as the view's
   *  other exits do: a fork's original, from the divider. The workspace
   *  rides along when the caller knows it. Absent where the view cannot
   *  leave (a shared chat), which shows no link. */
  onOpenThread?: (threadId: string, state: { workspaceId?: string }, taskId?: string) => void;
  onOpenFile?: OpenFileHandler;
  /** Brings a turn's deliverables deck into view as it unfolds. The deck owns
   *  no scroll container and must not grab one: the host's scroll controller
   *  re-asserts its own position on every content growth, which a fanning deck
   *  produces on every frame. Its absence just means the deck does not scroll. */
  onRevealFiles?: (messageId: string) => void;
  /** Brings a message into view and focus, for a link to it further on: a
   *  hand-off's report. Through the host's scroll controller for the reason
   *  above. False when the message is not drawn, so the link can go elsewhere. */
  onRevealMessage?: (messageId: string) => boolean;
  /** Goes to the original a bot's message quotes, as a jump to a turn does:
   *  brought into view and tinted, its turn paged in first when it is older
   *  than any loaded. Absent where nothing can jump (a share, a subagent's
   *  tab), which draws the quote plain. */
  onOpenQuoted?: (quote: ConversationQuote) => void;
  /** Saves a workspace file to disk. Separate from `onOpenFile` because a host
   *  may grant reading without granting download: a copy-link share does. Its
   *  absence is what hides the deliverable card's Download item. */
  onDownloadFile?: (path: string, workspaceId?: string) => void;
  /** Opens the host's Publish dialog on a workspace file, resolving once it
   *  closes; absent where nobody can publish (a shared chat). */
  onPublishFile?: (path: string, workspaceId?: string) => Promise<void>;
  /** The key a card's save is tracked under. The host builds it because only
   *  the host knows which workspace a card without its own names, and the
   *  click and the card's busy state must agree on it. */
  downloadKeyFor?: (path: string, workspaceId?: string) => string;
  onOpenSources?: (messageId: string) => void;
  /** Opens a pack's tab beside the chat, as a card's click asks (a stock's live chart); absent where there is no panel to land in. */
  onOpenPackTab?: (target: PackTarget) => void;
  /** Opens a file or a pack's target (a chart) beside the chat on one of its
   *  comments, by its kind; a kind with no place to land in is left out (a
   *  shared chat has none, the market page only its chart). */
  onOpenArtifactComment?: ArtifactCommentOpeners;
  /** Opens a tool call's result by id; the host reads the live record. */
  onToolCallDetailClick?: (toolCallId: string, agentId?: string) => void;
  onAnswerQuestion?: (answer: string, questionId: string, interruptId: string) => void;
  onSkipQuestion?: (questionId: string, interruptId: string) => void;
  onApproveCreateWorkspace?: (proposalData: Record<string, unknown>) => void;
  onRejectCreateWorkspace?: (proposalData: Record<string, unknown>) => void;
  onApproveStartQuestion?: (proposalData: Record<string, unknown>) => void;
  onRejectStartQuestion?: (proposalData: Record<string, unknown>) => void;
  onApproveAnalyst?: (proposal: AnalystProposalState, overrides: HandoffOverrides | undefined, proposalId: string, interruptId: string) => void;
  onRejectAnalyst?: (proposal: AnalystProposalState, proposalId: string, interruptId: string) => void;
  onApproveSecretaryAction?: (proposalData: Record<string, unknown>) => void;
  onRejectSecretaryAction?: (proposalData: Record<string, unknown>) => void;
  onResumeCreditPause?: (pauseId: string, interruptId: string) => void;
  /** `position` is the card's slot among its interrupt's action requests. The
   *  resume must answer all of them in order, and only the card knows where it
   *  sits, so it says rather than the hook looking it up. */
  /** `attemptId` rides along for a call the order gate keyed: the resume names
   *  it rather than trusting the slot, so a batch cannot misassign a verdict. */
  onApproveToolCall?: (approvalId: string, interruptId: string, position: ToolApprovalPosition, attemptId?: string, terms?: Record<string, unknown>) => void;
  onRejectToolCall?: (approvalId: string, interruptId: string, position: ToolApprovalPosition, message?: string, attemptId?: string) => void;
  onEditMessage?: (messageId: string, content: string) => void;
  /** Puts the focus in the composer: where a keyboard user goes after saving
   *  an edit, whose turn hides the message's own actions while it runs. */
  onFocusComposer?: () => void;
  /** The session's open edit boxes, which outlive the bubbles a reload
   *  remounts. Without it a bubble keeps its own while it lives. */
  editDrafts?: EditDraftStore;
  onRegenerate?: (messageId: string) => void;
  onRetry?: () => void;
  /** Retries on a model the user picks first: opens the composer's picker,
   *  and retries once a pick there has saved. */
  onRetryOnPickedModel?: () => void;
  /** Makes a new chat that carries on from this one through a turn, and opens
   *  it. Unlike edit and regenerate it changes nothing in this thread, so
   *  reading the thread is enough to offer it. It runs as the fork mutation
   *  (`useForkThread`), which the button reads its spinner from; refusals
   *  are the host's to show. Absent where no new chat can be made (a shared
   *  or subagent view). */
  onForkFromTurn?: (turnIndex: number) => void;
  /** Feedback is addressed by BACKEND TURN, not by bubble — a steering
   *  continuation rates the turn it continues. MessageList supplies the index. */
  onThumbUp?: (turnIndex: number) => Promise<FeedbackResult | null>;
  onThumbDown?: (turnIndex: number, issueCategories: string[], comment: string | null, consentHumanReview: boolean) => Promise<FeedbackResult | null>;
  /** Add to a sent thumbs-down's report, or withdraw it. */
  onThumbDownFollowUp?: (turnIndex: number, action: ThumbDownFollowUp) => Promise<ThumbDownFollowUpOutcome>;
  /** What a ShowWidget widget's prompt calls do here, one identity-stable
   *  object (`useWidgetPromptActions`). A call left out does nothing: a shared
   *  view answers none. */
  widgetPrompts?: WidgetPrompts;
  /** Puts what the user did in a connector's page in the message box, as a
   *  card that goes with the next message, in place of that page's last one;
   *  null takes it out. Absent where nothing can be sent. */
  onAppContext?: (widgetId: string, snapshot: WidgetContextSnapshot | null) => void;
  /** Asks for the reader's own waiting message to be read now, by the id it
   *  went out under: a steer's `requestKey` in the main transcript, an
   *  instruction's `inputId` in a task's. Resolves false when there was
   *  nothing left to do. Absent where no such message can wait (a shared or
   *  market view), which shows no Send now. */
  onSendNow?: (id: string) => Promise<boolean>;
  /** The thread a failed turn's card offers to report, once the server has
   *  named it. Absent where reporting is not offered (a shared view). */
  reportThreadId?: string;
  /** The thread's ratings are still loading, so a turn's rating is unknown. */
  feedbackLoading?: boolean;
}

const EMPTY_ACTIONS: MessageActions = Object.freeze({});

const MessageActionsContext = React.createContext<MessageActions>(EMPTY_ACTIONS);

/**
 * A transcript with navigation only — no edit/regenerate/feedback, no HITL
 * approvals. Named so a read-only host declares the contract instead of
 * relying on absent props to silently disable everything.
 */
export const READ_ONLY_MESSAGE_ACTIONS: MessageActions = Object.freeze({});

export function MessageActionsProvider({
  actions,
  children,
}: {
  actions: MessageActions;
  children: React.ReactNode;
}): React.ReactElement {
  return (
    <MessageActionsContext value={actions}>
      {children}
    </MessageActionsContext>
  );
}

// eslint-disable-next-line react-refresh/only-export-components
export function useMessageActions(): MessageActions {
  return React.useContext(MessageActionsContext);
}
