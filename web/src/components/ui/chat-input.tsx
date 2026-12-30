import React, { useState, useRef, useEffect, useCallback, useId, useImperativeHandle, useMemo } from 'react';
import { flushSync } from 'react-dom';
import { Plus, ChartCandlestick } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import { TokenUsageRing } from './token-usage-ring';
import type { TokenUsage } from '@/pages/ChatAgent/session/tokenUsage';
import { useModelPickerOptions } from '@/hooks/useModelPickerOptions';
import { usePreferences } from '@/hooks/usePreferences';
import { useEffectiveTuning, useModelProfileWriter } from '@/hooks/useModelProfile';
import { useFeatureEnabled } from '@/hooks/useFeatures';
import { useWorkspaceCapabilities } from '@/hooks/useSharedWorkspaces';
import { homeWorkspaceQuery } from '@/hooks/useHomeWorkspace';
import { useIsMobile } from '@/hooks/useIsMobile';
import { useLatestRef } from '@/hooks/useLatestRef';
import { onScreenKeyboardUp } from '@/lib/visualViewport';
import { useSeededModel } from '@/hooks/useSeededModel';
import { ChatInputRegistry, ContextBus } from '@/lib/contextBus';
import { AnimatePresence } from '@/lib/framer';
import { isImeComposing } from '@/lib/ime';
import { focusWithoutRing } from '@/lib/inputModality';
import { cn } from '@/lib/utils';
import { isChatCard, type WidgetContextSnapshot } from '@/lib/chatContext/contextSnapshot';
import './chat-input.css';
import type { TurnModel } from '@/types/chat';
import type { ComposerDraft, ComposerScope, ComposerSend, ContextPayload, HeldFile, MentionedFile, ModelOptions, SlashCommand, ThreadTuning, Workspace } from './chat-input.types';
import { isLargePaste, getModelDisplayName, sideChatPrompt, withGivenBack } from './chat-input.helpers';
import { useTierAllows } from '@/hooks/useTierAllows';
import { SPEEDS, offeredSpeeds, offersPersistent, persistentClosed, resolveEffort, runSpeed, speedOffPlan } from '@/lib/modelTuning';
import type { Speed } from '@/types/api';
import { PERSISTENT } from '@/lib/effortLabels';
import { ChatInputWidgetDeck, SlashCommandList } from './chat-input.parts';
import { MentionList } from './chat-input.mentionList';
import {
  ComposerAttachments, ComposerChips, DraftTokenLayer, DropOverlay, FilesHoldHint, SendStopButton, ToolbarOverflowMenu, VoiceButton, VoiceOverlay,
} from './chat-input.composerParts';
import { ComposerSuggestion, suggestionKeyAction } from './chat-input.suggestion';
import { ChatInputModelMenu, ModelTriggerMeasure } from './chat-input.modelMenu';
import type { ModelTuning } from './chat-input.modelTuning';
import { NoticePopover, type ComposerNotices } from './chat-input.notices';
import { deriveRecentModels } from './chat-input.models';
import { useToolbarItems } from './chat-input.toolbar';
import {
  useToolbarFold, CONTAINER_BORDER, CONTAINER_PX, GROUP_GAP, ICON_BUTTON_W, TOOLBAR_GAP,
} from './chat-input.useToolbarFold';
import { useMentions } from './chat-input.useMentions';
import { useDraftTokens } from './chat-input.useDraftTokens';
import { useSlashCommands } from './chat-input.useSlashCommands';
import { speechSupported, useVoiceInput } from './chat-input.useVoiceInput';
import { useFileAttachments } from './chat-input.useFileAttachments';
import { useComposerDraft } from './chat-input.useDraft';
import { useTextareaFit } from './chat-input.useTextareaFit';
import { useDeviceTuningLift } from './chat-input.useDeviceTuningLift';
import { readSubagentsDefault } from '@/lib/subagentsDefault';
import { pastedDraft } from './chat-input.clipboard';
import { readGivenBack, spellOutMentions, tokensOf } from './chat-input.draftTokens';
import { formatContextBlock, restoreSideReference, sideChatReferencePrefix } from './chat-input.wire';

const NO_FILES: readonly string[] = [];

/** What the empty box says of `@` where it lists files. */
const FILES_PLACEHOLDER = {
  'chat.placeholderDefault': 'chatView:chat.mention.filesPlaceholder',
  'sharedWorkspace.placeholder': 'chatView:chat.mention.filesPlaceholderShared',
} as const;

/** A thread that follows Settings for both. */
const FOLLOWS_SETTINGS = { reasoningEffort: null, speed: null } as const;

export interface ChatInputHandle {
  getModelOptions: () => ModelOptions;
  addContext: (ctx: ContextPayload) => void;
  removeSideReference: (sideId: string) => void;
  /**
   * Imperatively add a widget context snapshot to the deck. Local-only —
   * this does NOT publish to ContextBus. Use this when re-seeding the deck
   * from `location.state` after a navigate (e.g. dashboard → chat handoff).
   * Use `ContextBus.attach` when the user clicks "+" on a widget so every
   * mounted chat input sees it. A card already here for the same id stays
   * as it is, unless `replace` puts this newer one in its place.
   */
  addWidgetSnapshot: (snapshot: WidgetContextSnapshot, options?: { replace?: boolean }) => void;
  /** Takes a card out of the deck and returns it, for a message the box does not send itself. */
  takeWidgetSnapshot: (widgetId: string) => WidgetContextSnapshot | null;
  /** Replaces the text: pills it no longer names drop, and `commands` are picked beside it. */
  setValue: (text: string, commands?: SlashCommand[]) => void;
  /**
   * Puts back what was written elsewhere, or sent and handed back, without
   * losing what is typed here: the text into an empty box, else after it, a
   * blank line between, and the files and pills beside what is there now.
   * `focus: false` leaves focus where it is, for a draft that comes back
   * while the person may have moved on to something else.
   */
  giveBack: (
    text: string,
    files?: HeldFile[],
    rest?: Partial<Pick<ComposerDraft, 'mentions' | 'commands' | 'widgetSnapshots'>> & { focus?: boolean },
  ) => void;
  /** Sends what is written, as Enter does. Returns whether it went: false
   *  when there was nothing to send, or files hold it (`holdsSend`). */
  send: () => boolean;
  /** Whether files still uploading, or failed, hold the send. The hint
   *  beside Send says which; the draft waits in the box. */
  holdsSend: () => boolean;
  focus: () => void;
}


export interface ChatInputProps {
  /** The send is also the box as the person wrote it, for `giveBack` should it fail. */
  onSend: (send: ComposerSend) => void;
  disabled?: boolean;
  /** The draft may be written but not sent yet: another person's turn is
   *  running in the thread. The box keeps what is in it. */
  sendHeld?: boolean;
  isLoading?: boolean;
  /**
   * A compaction is in progress with no streaming turn (manual /compact|/offload
   * runs with isLoading=false). Surfaces the Stop button so the user can
   * interrupt it, just like a running turn. The Enter-key send path stays open
   * so a message typed now is queued (mirrors steering during a running turn).
   */
  isCompacting?: boolean;
  onStop?: () => void;
  placeholder?: string;
  /** A predicted next message, offered in the empty box in the placeholder's
   *  place: Tab or Right Arrow writes it there, Escape calls the dismissal. */
  suggestion?: string | null;
  onDismissSuggestion?: () => void;
  /** The files its turn can read by bare path, which `@` lists for a person
   *  with `file_mentions` on; null while they load. */
  files?: readonly string[] | null;
  /** Where the send goes. With `onScopeChange` the toolbar offers the scope
   *  picker. */
  scope?: ComposerScope;
  onScopeChange?: ((scope: ComposerScope) => void) | null;
  /** Shown in the scope picker while there is no workspace to pick. */
  emptyWorkspacesHint?: string | null;
  /** The send goes to Home with no scope picker to say so: a Home thread's,
   *  or the welcome's, whose first message opens one there. Its turns are the
   *  Chief of Staff's, as a send scoped to all workspaces is. */
  inHome?: boolean;
  /**
   * The Subagents switch, owned by a thread host (`useThreadSubagents`),
   * which also receives each flip through `onToggleSubagents`. Null while the
   * host has not read its thread's value, which hides the toggle rather than
   * claim one. A composer with no thread behind it leaves both unset: it then
   * holds the pick itself, shown over the user's default, and the send that
   * starts its thread carries it in its options.
   */
  subagentsAllowed?: boolean | null;
  onToggleSubagents?: ((next: boolean) => void) | null;
  workspaces?: Workspace[] | null;
  selectedWorkspaceId?: string | null;
  onWorkspaceChange?: ((wsId: string) => void) | null;
  onCaptureChart?: (() => void) | null;
  chartImage?: string | null;
  onRemoveChartImage?: (() => void) | null;
  prefillMessage?: string;
  onClearPrefill?: (() => void) | null;
  /**
   * External context attached by the host (e.g. a confirmed chart selection
   * rendered outside this input). When true, an empty text box still counts as
   * sendable — the selection carries its own instruction.
   */
  hasExternalContext?: boolean;
  tokenUsage?: TokenUsage | null;
  /** The thread's history is loading, so its usage is still to come: the
   *  ring holds its slot as an empty track until then. */
  tokenUsagePending?: boolean;
  /** The thread the context panel breaks down; absent for a chat with no
   *  thread yet. */
  threadId?: string | null;
  /** Ask the panel to accept the draft. Taking it commits the send. */
  onSideChat?: (take: () => ComposerSend | null) => void;
  onAction?: ((cmd: SlashCommand) => void) | null;
  /**
   * The model the pill shows and a send names, owned by the host's thread
   * (`useThreadModel`), which also receives each pick through `onPickModel`.
   * A composer with no thread behind it leaves both unset: it then holds the
   * pick itself, seeded from the account default, and the pick rides the next
   * send, which is how such a composer starts its thread on the chosen model.
   */
  model?: string | null;
  onPickModel?: ((model: string) => void) | null;
  /** The model a send names where the host's thread names another than the
   *  pill shows (`useThreadModel`'s `sendModel`); unset, the pill's. */
  sendModel?: string | null;
  /**
   * The thread's own reasoning effort and speed, over what Settings gives
   * its model, owned by a thread host (`useThreadTuning`), which also receives
   * each pick: the level, or null to follow Settings again. A composer with no
   * thread behind it leaves all three unset: it then holds the picks itself,
   * and a send hands them to the thread it starts. Either way a pick never
   * writes Settings, which is the only place a default is set.
   */
  tuning?: ThreadTuning;
  onPickReasoningEffort?: ((effort: string | null) => void) | null;
  onPickSpeed?: ((speed: Speed | null) => void) | null;
  /** No model menu: a thread whose model is not its sender's to pick (a
   *  workspace bot runs on its editors' choice, and the server drops a pick). */
  modelHidden?: boolean;
  threadModels?: string[];
  /** The model and level each turn on screen ran, where the server named it. */
  threadTurnModels?: TurnModel[];
  dropdownDirection?: 'up' | 'down';
  minRows?: number;
  /**
   * A status item the host shows at the end of the left tools (the chat view
   * docks its folded tray here). Outside the fold budget on purpose: a host's
   * status comes and goes on its own clock, and the toggles must not hop into
   * the overflow menu with it, so the model label gives up the room instead.
   * Only once the label is down to its floor does the status cost a slot.
   */
  toolbarStatus?: React.ReactNode;
  /** A strip the host draws across the top of the box, ruled off from the
   *  rest (the chat view's tray, for a reader who keeps it inside). */
  header?: React.ReactNode;
  /**
   * Context the host gathers above the text box, ruled off from it (the chat
   * view's queued file comments). The host owns what it holds and what a send
   * does with it; pair it with `hasExternalContext` when it makes an empty box
   * sendable. A press on it is its own and does not focus the text box.
   */
  deck?: React.ReactNode;
  /**
   * What a thread host says about the next send, each on the control it is
   * about: the model's notices on its pill, the subagents offer on its
   * toggle, a due summary on the context ring (`useComposerNotices`). Keep
   * its identity while nothing in it changes, as the memo below relies on.
   */
  notices?: ComposerNotices | null;
  /**
   * Where what is written here is kept unsent (`lib/composerDrafts`' `draftKeys`),
   * so leaving and coming back finds it in the box. A host that keeps this
   * composer mounted out of sight clears it meanwhile, so the draft shows in
   * one box at a time; a key that changes while set is the same message under
   * a new name, and the draft moves with it. Unset, nothing is kept.
   */
  draftKey?: string | null;
}

/* --- MAIN COMPONENT --- */

function settleAfterSend(field: HTMLTextAreaElement | null): void {
  if (!field) return;
  field.style.height = 'auto';
  // The answer lands where the on-screen keyboard is.
  if (onScreenKeyboardUp()) field.blur();
}

const NO_TURN_MODELS: TurnModel[] = [];

function ChatInput({
  onSend,
  disabled = false,
  sendHeld = false,
  isLoading = false,
  isCompacting = false,
  onStop,
  placeholder,
  suggestion = null,
  onDismissSuggestion,
  files = NO_FILES,
  // Scope picker
  scope,
  onScopeChange = null,
  emptyWorkspacesHint = null,
  inHome = false,
  // Subagents switch
  subagentsAllowed: hostSubagents,
  onToggleSubagents = null,
  // Workspace selector
  workspaces = null,
  selectedWorkspaceId = null,
  onWorkspaceChange = null,
  // Chart capture (trading)
  onCaptureChart = null,
  chartImage = null,
  onRemoveChartImage = null,
  // Prefill (trading)
  prefillMessage = '',
  onClearPrefill = null,
  // Host-attached context (e.g. a chart selection pill) that makes an empty box sendable
  hasExternalContext = false,
  // Token usage (context window progress)
  tokenUsage = null,
  tokenUsagePending = false,
  threadId,
  // Action commands (e.g. /compact) — dispatched on send, not on selection
  onSideChat,
  onAction = null,
  // Model selector
  model: hostModel,
  onPickModel = null,
  sendModel: hostSendModel,
  // Thread effort and speed
  tuning: hostTuning,
  onPickReasoningEffort = null,
  onPickSpeed = null,
  modelHidden = false,
  // All models used in this thread (listed under the favorites)
  threadModels: threadModelsProp = [],
  threadTurnModels = NO_TURN_MODELS,
  // Dropdown direction: 'up' (default, for bottom-positioned inputs) or 'down' (for mid-page inputs like ThreadGallery)
  dropdownDirection = 'up',
  // Minimum visible rows for the textarea (default 1 = compact; pass 2 for roomier non-ChatView callsites)
  minRows = 1,
  toolbarStatus = null,
  header = null,
  deck = null,
  notices = null,
  draftKey = null,
  ref,
}: ChatInputProps & { ref?: React.Ref<ChatInputHandle> }) {
  const { t } = useTranslation();
  const isMobile = useIsMobile();
  const { preferences, isLoaded: preferencesRead } = usePreferences();
  const marketWatchEnabled = useFeatureEnabled('market_watch');
  const mentionsFiles = useFeatureEnabled('file_mentions');
  const otherPref = (preferences as Record<string, Record<string, unknown>> | null)?.other_preference;
  const [message, setMessage] = useState('');
  // Where the message is going: Home for the Chief of Staff, else the
  // selected workspace. File uploads and the slash menu both aim at it.
  const queryClient = useQueryClient();
  const { data: homeWorkspaceId = null } = useQuery({
    ...homeWorkspaceQuery(queryClient),
    enabled: scope === 'all',
    select: (workspace) => workspace.workspace_id,
  });
  const slashWorkspaceId = scope === 'all' ? homeWorkspaceId : selectedWorkspaceId;
  const capabilities = useWorkspaceCapabilities(slashWorkspaceId);
  // Read when a file starts uploading, which is outside any render.
  const targetWorkspaceRef = useRef<string | null>(null);
  const {
    attachedFiles, uploadingCount, failedCount, isDragging,
    handleFiles, retryFile, restoreFiles, removeFile, discardFiles, takeFiles, holdsStale, forgetFiles,
    onDragEnter, onDragOver, onDragLeave, onDrop, handlePaste,
  } = useFileAttachments({ disabled, workspaceIdRef: targetWorkspaceRef, workspaceId: slashWorkspaceId ?? null });
  const [watchMode, setWatchMode] = useState(false);
  // The toggle state survives the feature going off (the pill just hides), so
  // every payload derives from this gated value.
  const effectiveMarketWatch = watchMode && marketWatchEnabled;

  // The model a send names. A thread host owns it. Without one the composer
  // holds it, starting on the account default, which with nothing saved is
  // the deployment's (see useSlotDefaultModels for why it waits on the
  // preference), and following the default when it changes. A turn in Home
  // starts on the deployment's over a Claude Code one the server does not
  // run there (see useTurnDefaultModel).
  const chiefOfStaff = inHome || scope === 'all';
  const { list, defaultModel, isLoading: modelsLoading, validModelNames } = useModelPickerOptions({
    surface: chiefOfStaff ? 'home' : 'workspace',
    workspaceId: selectedWorkspaceId,
    claudeCodeAllowed: capabilities.claudeCode,
  });
  const { metadata: modelMetadata, payers: modelPayers } = list;
  const tierAllows = useTierAllows();
  const [ownModel, setOwnModel] = useSeededModel(defaultModel);
  const pillModel = hostModel === undefined ? ownModel : hostModel;
  const sentModel = hostSendModel === undefined ? pillModel : hostSendModel;

  // Per-model tuning is an account preference, not a device one: the server
  // resolves ``profiles[<model>]`` for turns this input never starts (schedules,
  // automations, subagent role models). Only the device lift below writes it
  // from here; a pick in the menu is the thread's own.
  const { writeProfile: writeModelProfile } = useModelProfileWriter();

  // What Settings gives this model: its profile, else the account default,
  // else what the model declares. The level is clamped onto the model's
  // ladder, as the server runs it, so the menu's Default names one it lists.
  const { efforts: reasoningEfforts, effective: settingsTuning } = useEffectiveTuning(pillModel);
  const settingsEffort = settingsTuning.reasoning_effort && reasoningEfforts.length > 0
    ? resolveEffort(settingsTuning.reasoning_effort, reasoningEfforts)
    : settingsTuning.reasoning_effort;

  // The thread's own picks over Settings. A thread host owns them. Without
  // one the composer holds them, following Settings until touched.
  const [ownTuning, setOwnTuning] = useState<{ reasoningEffort: string | null; speed: Speed | null }>(FOLLOWS_SETTINGS);
  const tuning = hostTuning === undefined ? ownTuning : hostTuning;
  // What a send carries as the turn's level, and what the pill shows of it.
  // Saves and Settings writes are optimistic and not awaited, so between a
  // pick and its write landing the composer already shows the pick while the
  // row the server reads still holds the old level. Sending nothing would let
  // the server resolve against the row the write is still replacing, so the
  // turn runs a setting the screen no longer shows. Sending what is displayed
  // cannot disagree with it. The level goes out unclamped, as the row holds
  // it: every client of the turn, a fallback model included, clamps it onto
  // its own ladder, and a turn no composer started reads the same level from
  // the row. Only the pill clamps, onto this model's ladder, which names none
  // until the ladder is known. A thread whose row is unread shows and sends
  // none, since Settings may not be what it runs, and the server runs the
  // thread's own.
  const sentEffort = tuning.reasoningEffort === undefined
    ? null
    : tuning.reasoningEffort ?? settingsTuning.reasoning_effort;
  const resolvedEffort = tuning.reasoningEffort === undefined
    ? null
    : tuning.reasoningEffort === null
      ? settingsEffort
      // Persistent sits beside the ladder, so it shows only where the model
      // offers it; elsewhere the pill shows the Settings level the server runs.
      : tuning.reasoningEffort === PERSISTENT
        ? (pillModel && offersPersistent(modelMetadata[pillModel], modelPayers[pillModel]) ? PERSISTENT : settingsEffort)
        : resolveEffort(tuning.reasoningEffort, reasoningEfforts);
  // A speed can need a higher plan than its model on credits. Short of it, or
  // on a model without the speed, the composer shows the Standard the server
  // runs. A send still names the speed as chosen where only the model lacks
  // it, as the level goes out unclamped above: the catalog may not be read
  // yet, and a subagent's model may have the speed.
  const pillMeta = pillModel ? modelMetadata[pillModel] : undefined;
  const pillPayer = pillModel ? modelPayers[pillModel] : undefined;
  const speedsOffPlan = useMemo(
    () => SPEEDS.filter((speed) => speedOffPlan(pillMeta, speed, pillPayer, tierAllows)),
    [pillMeta, pillPayer, tierAllows],
  );
  const onPlan = (speed: Speed) => (speedsOffPlan.includes(speed) ? 'standard' : speed);
  const settingsSpeed = runSpeed(pillMeta, onPlan(settingsTuning.speed));
  const sentSpeed = tuning.speed === undefined ? null : onPlan(tuning.speed ?? settingsTuning.speed);
  const resolvedSpeed = sentSpeed && runSpeed(pillMeta, sentSpeed);
  // A composer with no thread behind it hands its picks to the thread its
  // send starts, which keeps them as its own.
  const ownOverrides = useMemo(() => (hostTuning === undefined ? {
    ...(ownTuning.reasoningEffort !== null ? { reasoningEffortOverride: ownTuning.reasoningEffort } : {}),
    ...(ownTuning.speed !== null ? { speedOverride: ownTuning.speed } : {}),
  } : {}), [hostTuning, ownTuning]);

  // The Subagents switch a send names. A thread host owns it. Without one the
  // composer holds a pick, null until touched so the toggle shows the user's
  // default, and a send names only that pick, leaving the default to the
  // server. Until the default is read the toggle shows what no preference
  // means, which a stored default may contradict, so a send names what it
  // shows.
  const [ownSubagents, setOwnSubagents] = useState<boolean | null>(null);
  const ownShown = ownSubagents ?? readSubagentsDefault(preferences);
  const shownSubagents = hostSubagents === undefined ? ownShown : hostSubagents;
  const draftSubagents = hostSubagents === undefined
    ? ownSubagents ?? (preferencesRead ? undefined : ownShown)
    : undefined;
  const handleToggleSubagents = useCallback((next: boolean) => {
    if (hostSubagents === undefined) setOwnSubagents(next);
    else onToggleSubagents?.(next);
  }, [hostSubagents, onToggleSubagents]);

  const handlePickModel = useCallback((model: string) => {
    // The checked row is the model the composer already runs.
    if (model === pillModel) return;
    if (hostModel === undefined) setOwnModel(model);
    else onPickModel?.(model);
  }, [pillModel, hostModel, setOwnModel, onPickModel]);

  const hasSpeeds = offeredSpeeds(pillMeta).length > 0;

  // Pictures handed over that are still being taken: the send waits for them.
  const [cardsComing, setCardsComing] = useState(0);
  // Widget context deck state. Snapshots arrive via ContextBus.attach (when
  // the user clicks "+" on any widget on the page) or via addWidgetSnapshot
  // (when re-seeding from location.state after a navigate). Each input
  // mirrors the same global ContextBus state so two visible inputs always
  // show the same deck.
  const [widgetSnapshots, showWidgetSnapshots] = useState<WidgetContextSnapshot[]>([]);
  // Beside the state, for a card put in and taken out before a render: a
  // connector's page says what the user picked and sends a message at once.
  const deckRef = useRef<WidgetContextSnapshot[]>([]);
  const setWidgetSnapshots = useCallback((next: (prev: WidgetContextSnapshot[]) => WidgetContextSnapshot[]) => {
    deckRef.current = next(deckRef.current);
    showWidgetSnapshots(deckRef.current);
  }, []);
  const [deckFanned, setDeckFanned] = useState(false);

  const textareaRef = useRef<HTMLTextAreaElement>(null);
  const fileInputRef = useRef<HTMLInputElement>(null);
  const chatContainerRef = useRef<HTMLDivElement>(null);
  // The composer box as state too: the mobile menus portal into it, and render
  // may only read it from state. The callback ref keeps the ref filled for the
  // effects and hooks that read it after commit.
  const [chatContainer, setChatContainer] = useState<HTMLDivElement | null>(null);
  const attachChatContainer = useCallback((el: HTMLDivElement | null) => {
    chatContainerRef.current = el;
    setChatContainer(el);
  }, []);

  // @ mentions and /slash commands — trigger detection, filtering,
  // selection and menu keyboard navigation live in these two machines. Both
  // return fresh objects each render, so hooks below depend on the individual
  // (memoized) members rather than the machine itself.
  const mentions = useMentions({
    textareaRef,
    message,
    setMessage,
    place: { threadId: threadId ?? null, workspaceId: chiefOfStaff ? null : selectedWorkspaceId },
    files,
    listsFiles: mentionsFiles,
  });
  // The workspace context scopes the slash menu: inside a workspace the
  // enabled-skill list is the workspace-effective one (workspace-scoped
  // skills included, its disables applied). The Chief of Staff runs in Home,
  // which loads its skills as any workspace does, so the menu lists Home's
  // rather than those of the workspace the picker remembers.
  useEffect(() => {
    targetWorkspaceRef.current = slashWorkspaceId ?? null;
  }, [slashWorkspaceId]);
  const slash = useSlashCommands({ textareaRef, message, setMessage, sideChatAvailable: !!onSideChat, workspaceId: slashWorkspaceId, skillsAllowed: capabilities.skills });
  const {
    mentionedFiles, setMentionedFiles, pruneRemoved: pruneMentions, detectTrigger: detectMention,
    close: closeMentions, reset: resetMentions, handleKeyDown: mentionKeyDown, open: mentionsOpen, addMention, removeMention, words: mentionWords, bots: ownBots, mayName,
  } = mentions;
  const {
    slashCommands, pruneRemoved: pruneSlash, detectTrigger: detectSlash,
    close: closeSlash, reset: resetSlash, restore: restoreSlash, handleKeyDown: slashKeyDown,
  } = slash;

  // Pills whose /{command} or @mention text was deleted go with it, though a
  // thread's title may read the same.
  const pruneDraft = useCallback((draft: string, pasted: readonly MentionedFile[] = []) => {
    const typed = tokensOf([...mentionedFiles, ...pasted]).reduce((text, token) => text.replaceAll(token, ' '), draft);
    pruneSlash(typed);
    pruneMentions(typed);
  }, [mentionedFiles, pruneSlash, pruneMentions]);
  // The words of the draft that stand for a skill, a file or a bot.
  const draftTokens = useMemo(() => [
    ...slashCommands.map((c) => `/${c.name}`),
    ...mentionWords,
  ], [slashCommands, mentionWords]);
  const {
    heldMentions, inline, chips, addQuote, handleSelect, handleQuotePress, handleKeyDown: tokenKeyDown, handleCopy, handlePaste: handleDraftPaste, keepWhole,
  } = useDraftTokens({
    textareaRef, message, setMessage, mentions, draftTokens,
    // The word a menu was open for may be gone with what was cut.
    onEdit: (draft, pasted) => { pruneDraft(draft, pasted); closeMentions(); closeSlash(); },
  });

  // A draft replaces the box's words outright: `giveBack` appends to them,
  // numbering its quotes after those already there.
  const fillDraft = useCallback((draft: Pick<ComposerDraft, 'text' | 'mentions' | 'commands'>) => {
    setMessage(draft.text);
    setMentionedFiles(draft.mentions.map(restoreSideReference));
    resetSlash();
    restoreSlash(draft.commands);
  }, [setMentionedFiles, resetSlash, restoreSlash]);
  const { dropDraft, restoringFiles } = useComposerDraft({
    draftKey,
    text: message,
    mentions: heldMentions,
    commands: slashCommands,
    files: attachedFiles,
    fill: fillDraft,
    restoreFiles,
    forgetFiles,
  });

  // Voice input (speech recognition) — see chat-input.useVoiceInput.
  const { isListening, toggleListening, stopListening, abandonListening } = useVoiceInput({ message, setMessage, isLoading });

  const givenBackBesideRef = useLatestRef(mentionedFiles);
  const ownBotsRef = useLatestRef(ownBots);

  // The handle is built before the send below, so it reaches it through here.
  const sendRef = useRef<() => boolean>(() => false);
  const holdsRef = useRef(false);

  // Expose addContext method for external callers (e.g. FilePanel, message selection)
  useImperativeHandle(ref, () => ({
    getModelOptions() {
      return {
        model: sentModel,
        reasoningEffort: sentEffort,
        speed: sentSpeed,
        marketWatch: effectiveMarketWatch,
        subagentsAllowed: draftSubagents,
        ...ownOverrides,
      };
    },
    removeSideReference(sideId) {
      // A quoted exchange remains usable after its source is deleted.
      setMentionedFiles((held) => held.filter((m) => !(m.kind === 'chip' && m.source === 'side-chat'
        && m.sideId === sideId && m.snippet.startsWith(sideChatReferencePrefix(sideId)))));
    },
    addContext(ctx) {
      // Dictation rewrites the draft from what it held when it started.
      if (ctx.kind !== 'chip' && ctx.kind !== 'card') abandonListening();
      switch (ctx.kind) {
        case 'file':
          // Its `@path` is a word of the draft, beside the mention.
          addMention(ctx);
          setMessage((prev) => {
            if (prev.includes('@' + ctx.path)) return prev;
            const prefix = prev && !prev.endsWith(' ') ? prev + ' ' : prev;
            return prefix + '@' + ctx.path + ' ';
          });
          break;
        case 'quote':
          addQuote(ctx);
          break;
        case 'chip':
          addMention(ctx);
          break;
        case 'card': {
          const from = latestSend.current.draft.threadId;
          setCardsComing((n) => n + 1);
          void ctx.card.catch(() => null).then((card) => {
            setCardsComing((n) => n - 1);
            // Made for another conversation's draft, it is not this one's.
            if (card && latestSend.current.draft.threadId === from) setWidgetSnapshots((prev) => [...prev, card]);
          });
          break;
        }
        case 'attachment': {
          const { files, text } = ctx;
          if (files.length) handleFiles(files);
          if (text) setMessage((prev) => (prev.trim() ? `${prev.trimEnd()}\n${text}` : text));
          break;
        }
      }
      // Focus the textarea
      setTimeout(() => focusWithoutRing(textareaRef.current), 0);
    },
    addWidgetSnapshot(snapshot, { replace = false } = {}) {
      setWidgetSnapshots((prev) => {
        if (prev.some((s) => s.widget_id === snapshot.widget_id)) {
          return replace ? prev.map((s) => (s.widget_id === snapshot.widget_id ? snapshot : s)) : prev;
        }
        return [...prev, snapshot];
      });
    },
    takeWidgetSnapshot(widgetId) {
      const card = deckRef.current.find((s) => s.widget_id === widgetId) ?? null;
      if (card) setWidgetSnapshots((prev) => prev.filter((s) => s !== card));
      return card;
    },
    setValue(text, commands = []) {
      // Dictation rewrites the draft from what it held when it started.
      abandonListening();
      setMessage(text);
      // Pills follow the text, as typing prunes them: one the new text no
      // longer names would otherwise ride the next send unseen.
      pruneDraft(text);
      restoreSlash(commands);
      // A draft handed in by another surface (a palette's Enter, a starter's
      // click) carries on that action, so it draws no keyboard ring.
      setTimeout(() => focusWithoutRing(textareaRef.current), 0);
    },
    giveBack(text, files = [], { mentions = [], commands = [], widgetSnapshots: cards = [], focus = true } = {}) {
      // Through a ref, for what else comes back in the same commit to number against.
      const back = readGivenBack(text, mentions.map(restoreSideReference), givenBackBesideRef.current, { bots: ownBotsRef.current });
      givenBackBesideRef.current = [...givenBackBesideRef.current, ...back.mentions];
      if (back.text) setMessage((prev) => withGivenBack(prev, back.text));
      restoreFiles(files);
      if (back.mentions.length > 0) setMentionedFiles((prev) => [...prev, ...back.mentions]);
      restoreSlash(commands);
      // One card a widget, the newest: one put here since stays.
      const latest = [...new Map(cards.map((c) => [c.widget_id, c])).values()];
      setWidgetSnapshots((prev) => [...prev, ...latest.filter((c) => !prev.some((s) => s.widget_id === c.widget_id))]);
      // Handed back by the app, not reached by a key: no keyboard ring.
      if (focus) setTimeout(() => focusWithoutRing(textareaRef.current), 0);
    },
    send() {
      return sendRef.current();
    },
    holdsSend() {
      return holdsRef.current || holdsStale();
    },
    focus() {
      textareaRef.current?.focus();
    },
  }), [setWidgetSnapshots, sentModel, sentEffort, sentSpeed, effectiveMarketWatch, draftSubagents, ownOverrides, mentionedFiles, setMentionedFiles, addMention, addQuote, restoreFiles, holdsStale, restoreSlash, pruneDraft, handleFiles, abandonListening]);

  // Subscribe to ContextBus so this input mirrors the global widget-context
  // deck. Multiple chat inputs can be visible simultaneously (hero card +
  // ConversationWidget): they all subscribe and stay in sync. Detach events
  // come from another input's deck card "×" — we filter our own state to
  // match.
  useEffect(() => {
    const off = ContextBus.subscribe((event) => {
      if (event.type === 'attach') {
        setWidgetSnapshots((prev) => {
          if (prev.some((s) => s.widget_id === event.snapshot.widget_id)) return prev;
          return [...prev, event.snapshot];
        });
      } else if (event.type === 'detach') {
        setWidgetSnapshots((prev) => prev.filter((s) => s.widget_id !== event.widgetId));
      } else if (event.type === 'clear') {
        setWidgetSnapshots((prev) => prev.filter(isChatCard));
      }
    });
    return off;
  }, []);
  const clearDeck = useCallback(() => {
    setWidgetSnapshots(() => []);
    ContextBus.clear();
  }, [setWidgetSnapshots]);

  // Register this chat input's root element so the global ContextOverflowPill
  // can probe visibility via IntersectionObserver and only show when zero
  // chat inputs are in the viewport.
  useEffect(() => {
    const el = chatContainerRef.current;
    if (!el) return;
    const off = ChatInputRegistry.register(el);
    return off;
  }, []);

  // Prefill support
  useEffect(() => {
    if (prefillMessage) {
      setMessage(prefillMessage);
      onClearPrefill?.();
    }
  }, [prefillMessage, onClearPrefill]);

  // Effort and fast-mode picks this device still holds go up to the account profile.
  useDeviceTuningLift({
    pillModel, preferences, modelMetadata, reasoningEfforts, writeProfile: writeModelProfile,
  });

  // The menu names null for the level Settings gives, which returns the
  // thread to following Settings rather than pinning today's value.
  const handleReasoningEffortChange = useCallback((effort: string | null) => {
    if (effort === tuning.reasoningEffort) return;
    if (hostTuning === undefined) setOwnTuning((prev) => ({ ...prev, reasoningEffort: effort }));
    else onPickReasoningEffort?.(effort);
  }, [tuning.reasoningEffort, hostTuning, onPickReasoningEffort]);

  // Speed has no Default of its own in the menu, so the speed Settings gives
  // this model stands for it: picking that one follows Settings again.
  const handleSpeedChange = useCallback((speed: Speed) => {
    const next = speed === settingsSpeed ? null : speed;
    if (next === tuning.speed) return;
    if (hostTuning === undefined) setOwnTuning((prev) => ({ ...prev, speed: next }));
    else onPickSpeed?.(next);
  }, [settingsSpeed, tuning.speed, hostTuning, onPickSpeed]);

  const { tokenLayerRef } = useTextareaFit({ textareaRef, chatContainerRef, chatContainer, message, chipCount: chips.length, tokenCount: draftTokens.length });

  // Large text pastes condense into a pill (snippet-mention mechanics) instead
  // of flooding the draft. File pastes keep priority — handlePaste prevents
  // default when it takes the clipboard.
  const handleTextareaPaste = useCallback((e: React.ClipboardEvent<HTMLTextAreaElement>) => {
    handlePaste(e);
    if (e.defaultPrevented) return;
    const text = e.clipboardData.getData('text/plain');
    // A copied draft is as long as it reads: a long quote in it is a short token.
    if (!isLargePaste(pastedDraft(e.clipboardData)?.text ?? text)) {
      handleDraftPaste(e);
      return;
    }
    e.preventDefault();
    addMention({ kind: 'chip', source: 'paste', snippet: text, label: t('context.pastedLines', { count: text.split('\n').length }) });
  }, [handlePaste, handleDraftPaste, addMention, t]);

  // Detect @ and / triggers on input change
  const handleChange = useCallback((e: React.ChangeEvent<HTMLTextAreaElement>) => {
    const val = keepWhole(e);
    setMessage(val);
    const cursorPos = e.target.selectionStart;

    pruneDraft(val);

    // A live /slash trigger wins: the two menus never show at once.
    if (detectSlash(val, cursorPos)) closeMentions();
    else detectMention(val, cursorPos);
  }, [keepWhole, pruneDraft, detectSlash, detectMention, closeMentions]);

  // Close both autocompletes on blur
  const handleBlur = useCallback(() => {
    setTimeout(() => {
      closeMentions();
      closeSlash();
    }, 200);
  }, [closeMentions, closeSlash]);

  // --- Send ---
  const aside = onSideChat ? sideChatPrompt(message) : null;
  const startsSideChat = aside !== null;
  const hasContent = message.trim() || attachedFiles.length > 0 || !!chartImage || chips.length > 0 || widgetSnapshots.length > 0 || hasExternalContext;
  // A file still uploading has nothing to send yet, and a failed one is never
  // dropped unseen: either holds the send until it is ready or removed, and
  // says so. A draft's files still on their way back hold it too, as does a
  // card still being made, for the moment that takes.
  const uploadsHold = uploadingCount > 0 || failedCount > 0;
  const filesHold = aside !== '' && (uploadsHold || restoringFiles || cardsComing > 0);
  const canSend = !!hasContent && !disabled && !filesHold && (!sendHeld || startsSideChat);

  // Only over a box with nothing in it at all, and only where a send would
  // start the turn the suggestion is for.
  const suggestionId = useId();
  // An id each, as a menu stays mounted while it closes and the other opens.
  const mentionListId = useId();
  const slashListId = useId();
  const menuId = mentionsOpen ? mentionListId : slash.open ? slashListId : undefined;
  const chosenRow = mentionsOpen ? mentions.activeIndex : slash.open && slash.filtered.length > 0 ? slash.activeIndex : -1;
  const offered = suggestion && message === '' && !hasContent && slashCommands.length === 0 && !restoringFiles
    && !disabled && !sendHeld && !isLoading && !isCompacting && !isListening ? suggestion : null;
  const acceptSuggestion = useCallback(() => {
    const field = textareaRef.current;
    if (!offered || !field) return;
    flushSync(() => setMessage(offered));
    focusWithoutRing(field);
    field.setSelectionRange(offered.length, offered.length);
  }, [offered]);

  const takeSend = useCallback((nextTurn = false): ComposerSend | null => {
    if (!textareaRef.current || !canSend) return null;
    // A bare /btw opens an empty composer. Keep chips, files and widget
    // snapshots visible in the parent until a question actually takes them.
    const bareSideChat = aside === '';
    const readyAttachments = bareSideChat ? [] : takeFiles();
    // A file too old to name uploads again, and the send waits for it as for
    // any upload; the hold shows before the render that counts it.
    if (!readyAttachments) {
      holdsRef.current = true;
      return null;
    }
    // What has a token goes where it sits among the typed words. Chips' blocks trail.
    let finalMessage = spellOutMentions(aside ?? message, inline, mayName);
    if (!bareSideChat && chips.length > 0) {
      const blocks = chips.map((f) => formatContextBlock(f, t));
      finalMessage = finalMessage.trimEnd() + '\n' + blocks.join('\n');
    }
    if (!bareSideChat) dropDraft();
    const cards = !bareSideChat && widgetSnapshots.length ? widgetSnapshots : undefined;
    const send: ComposerSend = {
      text: message,
      files: readyAttachments,
      mentions: bareSideChat ? [] : heldMentions,
      commands: slashCommands,
      widgetSnapshots: cards,
      message: finalMessage,
      modelOptions: {
        model: sentModel,
        reasoningEffort: sentEffort,
        speed: sentSpeed,
        marketWatch: effectiveMarketWatch,
        subagentsAllowed: draftSubagents,
        ...ownOverrides,
        widgetSnapshots: cards,
        ...(nextTurn ? { nextTurn } : {}),
      },
    };
    setMessage('');
    if (!bareSideChat) resetMentions();
    resetSlash();
    // Clear widget deck on send. Other mounted chat inputs hear the same
    // clear via ContextBus and drop the dashboard's cards too.
    if (!bareSideChat && widgetSnapshots.length > 0) {
      clearDeck();
    }
    setDeckFanned(false);
    settleAfterSend(textareaRef.current);
    return send;
  }, [canSend, aside, message, effectiveMarketWatch, draftSubagents, takeFiles,
    heldMentions, inline, mayName, chips, resetMentions, slashCommands, resetSlash,
    sentModel, sentEffort, sentSpeed, ownOverrides, widgetSnapshots, clearDeck, dropDraft, t]);
  const draft = useMemo(() => ({ threadId, message, mentionedFiles, attachedFiles, widgetSnapshots, slashCommands }),
    [threadId, message, mentionedFiles, attachedFiles, widgetSnapshots, slashCommands]);
  const latestSend = useLatestRef({ takeSend, draft });

  /** Whether it sent. `nextTurn` queues it to be the next turn while one runs. */
  const handleSend = useCallback((nextTurn = false): boolean => {
    if (!canSend) return false;

    if (startsSideChat && onSideChat) {
      // A leave dialog may outlive this draft. Never consume a replacement.
      let taken = false;
      onSideChat(() => {
        const current = latestSend.current;
        if (taken || current.draft !== draft) return null;
        const send = current.takeSend();
        taken = !!send;
        return send;
      });
      return taken;
    }

    // System action commands (/compact, /offload) are standalone: they run on
    // send rather than starting a chat turn. If any are present, fire them and
    // clear the input — don't dispatch a message.
    const actionCommands = slashCommands.filter((c) => c.type === 'action');
    if (actionCommands.length > 0) {
      actionCommands.forEach((c) => onAction?.(c));
      // Fully reset the draft, same as a normal send — an action must not leave
      // staged attachments / mentions / widget context behind for the next turn.
      setMessage('');
      resetSlash();
      discardFiles();
      resetMentions();
      if (widgetSnapshots.length > 0) {
        clearDeck();
      }
      setDeckFanned(false);
      settleAfterSend(textareaRef.current);
      return true;
    }

    const send = takeSend(nextTurn);
    if (!send) return false;
    onSend(send);
    return true;
  }, [canSend, startsSideChat, onSideChat, latestSend, draft, takeSend,
    slashCommands, onAction, resetSlash, discardFiles, resetMentions, widgetSnapshots, clearDeck, onSend]);
  useEffect(() => {
    holdsRef.current = filesHold;
    sendRef.current = handleSend;
  }, [filesHold, handleSend]);

  // --- Keyboard & Language Detection ---
  const handleKeyDown = useCallback((e: React.KeyboardEvent<HTMLTextAreaElement>) => {
    // If user starts typing while voice input is active, terminate the voice input.
    // We treat any single character key or delete/backspace as a signal to stop.
    if (isListening && (e.key.length === 1 || e.key === 'Backspace' || e.key === 'Delete')) {
      stopListening();
    }

    if (isImeComposing(e)) return;

    // An open autocomplete owns the navigation keys (slash menu first — it
    // suppresses the mention menu while active).
    if (slashKeyDown(e)) return;
    if (mentionKeyDown(e)) return;
    if (tokenKeyDown(e)) return;

    const suggestionAction = offered ? suggestionKeyAction(e) : null;
    if (suggestionAction) {
      e.preventDefault();
      if (suggestionAction === 'accept') acceptSuggestion();
      else onDismissSuggestion?.();
      return;
    }

    if (e.key === 'Enter') {
      // Cmd/Ctrl+Enter inserts a newline at the cursor (browsers suppress this by default)
      if (e.metaKey || e.ctrlKey) {
        e.preventDefault();
        const ta = textareaRef.current;
        if (ta) {
          const start = ta.selectionStart;
          const end = ta.selectionEnd;
          const next = message.slice(0, start) + '\n' + message.slice(end);
          setMessage(next);
          requestAnimationFrame(() => {
            ta.setSelectionRange(start + 1, start + 1);
          });
        }
        return;
      }
      if (!e.shiftKey && !onScreenKeyboardUp()) {
        e.preventDefault();
        handleSend(e.altKey);
      }
    }
  }, [slashKeyDown, mentionKeyDown, tokenKeyDown, offered, acceptSuggestion, onDismissSuggestion, handleSend, isListening, stopListening, message]);

  /* --- Progressive toolbar folding ---
   *
   * The labeled toggles fold into a ⋯ overflow menu only when the measured row
   * can't hold them — whatever fits stays inline, the rest overflows in
   * declaration (priority) order. Widths come from a hidden measure row that
   * renders the SAME components, so any locale / workspace name / model label
   * is measured, never guessed. */
  const subagentsRef = useRef<HTMLButtonElement>(null);
  const overflowRef = useRef<HTMLButtonElement>(null);
  const toolbarItems = useToolbarItems({
    scope, onScopeChange, emptyWorkspacesHint,
    subagentsAllowed: shownSubagents, onToggleSubagents: handleToggleSubagents,
    watchMode, setWatchMode, marketWatchEnabled,
    workspaces, selectedWorkspaceId, onWorkspaceChange,
    menuDirection: dropdownDirection,
    menuContainer: chatContainer,
    draftRef: textareaRef,
    subagentsRef,
  });
  // The model pill names the level and the picker sets it; the level is the
  // first of the pill to go when the toolbar is short of room.
  // The API runs a thread in persistent mode only while every turn on it did,
  // so once one ran any other way the row stays, greyed, saying why. The
  // server holds the same rule over the whole thread, not only what is loaded.
  const persistentBlocked = pillModel && persistentClosed(pillModel, modelMetadata[pillModel], threadTurnModels)
    ? t('chatView:chat.modelSelector.persistentNewThread')
    : undefined;
  const persistent = useMemo(() => ({ blocked: persistentBlocked }), [persistentBlocked]);
  const modelTuning = useMemo<ModelTuning>(() => ({
    reasoningEffort: resolvedEffort,
    defaultEffort: settingsEffort,
    onReasoningEffortChange: handleReasoningEffortChange,
    speed: resolvedSpeed,
    onSpeedChange: handleSpeedChange,
    speedsOffPlan,
    persistent,
  }), [speedsOffPlan, resolvedEffort, settingsEffort, handleReasoningEffortChange, resolvedSpeed, handleSpeedChange, persistent]);

  // A compaction just landed counts too: the ring stays, empty, until the
  // next call reports the window it left.
  const usageCounted = !!(tokenUsage && tokenUsage.threshold > 0 && (tokenUsage.total > 0 || tokenUsage.compacted));
  // A due summary keeps the ring up where the window is not counted yet (a
  // thread loaded with no call replayed, say), since the ring is where it is said.
  const summary = notices?.summary ?? null;
  const ringVisible = usageCounted || !!summary;
  const ringSlot = ringVisible || tokenUsagePending;
  const micReserved = speechSupported && !!otherPref?.voice_input_enabled;
  // Right group: the model pill (measured), the mic, and send/stop. A turn
  // hides the mic but keeps its room, so the fold set holds through it.
  const rightGroup = (model: number) => GROUP_GAP + model
    + (micReserved ? TOOLBAR_GAP + ICON_BUTTON_W : 0)
    + TOOLBAR_GAP + ICON_BUTTON_W;
  const { measureRowRef, statusRef, fold } = useToolbarFold({
    containerRef: chatContainerRef,
    items: toolbarItems,
    // The model pill is measured too, but it isn't foldable. Its label joins
    // the key because an authored display_name comes with the models request,
    // which can land after the pill was first measured under the key's label.
    measureKey: `${pillModel}|${getModelDisplayName(pillModel, modelMetadata)}|${reasoningEfforts.join(',')}|${resolvedEffort}|${hasSpeeds}`,
    // Left of the first pill: container border + px-3, the attach button, and
    // the optional ring / chart-capture button (see the action bar below).
    fixedLeft: CONTAINER_BORDER + CONTAINER_PX + ICON_BUTTON_W
      + (ringSlot ? TOOLBAR_GAP + ICON_BUTTON_W : 0)
      + (onCaptureChart ? TOOLBAR_GAP + ICON_BUTTON_W : 0),
    rightReserve: (widths) => rightGroup(modelHidden ? 0 : widths.model ?? 0),
    rightFloor: (widths) => rightGroup(modelHidden ? 0 : widths.modelFloor ?? 0),
  });
  const inlineItems = toolbarItems.filter((i) => fold.inline.has(i.id));
  const foldedItems = toolbarItems.filter((i) => fold.folded.includes(i.id));
  // Folded into ⋯, the toggle's offer points at ⋯, where the toggle now is.
  const subagentsAnchor = fold.folded.includes('subagents') ? overflowRef : subagentsRef;
  // The subagents offer waits while ⋯ is open: its toggle there keeps the
  // menu open, and the offer would open over it. A menu gone with the last
  // folded item never says it closed.
  const [overflowOpen, setOverflowOpen] = useState(false);
  if (overflowOpen && foldedItems.length === 0) setOverflowOpen(false);

  const recentModels = deriveRecentModels({ selectedModel: pillModel, threadModels: threadModelsProp, validModelNames })
    .filter((m) => !list.favorites.includes(m));

  return (
    <div
      className="relative w-full"
      onDragEnter={onDragEnter}
      onDragOver={onDragOver}
      onDragLeave={onDragLeave}
      onDrop={onDrop}
    >
      {/* Main Container. 16px, concentric with the 8px send button set 8px
          into the corner (DESIGN.md, Radius). Terminal and Soft state
          their own corners for the composer, its send button and the rows
          stacked on it (--cs-composer-*, styles/cardStyle.css); the drag and
          recording overlays repeat the corner, and the open styles draw the
          edge in theirs. */}
      <div
        ref={attachChatContainer}
        data-composer-box
        className={cn('chat-input-container owns-its-edge scroll-mb-2 flex flex-col items-stretch relative z-10 rounded-[var(--cs-composer-radius,16px)] cursor-text border border-[color:var(--color-shell-edge,var(--color-border-input))] bg-(--color-bg-card)', isListening && 'recording')}
        onClick={(event) => {
          // A press on a control in the box is that control's, and the deck
          // above the text is its own surface: focusing the text there would
          // raise a phone's keyboard over the page the press was about.
          if (event.target instanceof Element && event.target.closest('button, a, input, select, [role="button"], [data-composer-deck]')) return;
          textareaRef.current?.focus();
        }}
      >
        {isListening && <VoiceOverlay />}
        {header}
        <div className="flex flex-col px-3 pt-3 pb-2 gap-2">

          {/* The deck folds, and the column's gap below it cannot: a gap lands
              whole the frame the deck mounts and vanishes the frame it hides.
              The deck carries the gap as its own bottom margin, inside the
              fold, and this cancels the column's. */}
          {deck && <div data-composer-deck className="-mb-2">{deck}</div>}

          {/* Widget context deck — top card visible, others peek behind */}
          {widgetSnapshots.length > 0 && (
            <ChatInputWidgetDeck
              snapshots={widgetSnapshots}
              fanned={deckFanned}
              boundaryRef={chatContainerRef}
              onToggle={() => setDeckFanned((p) => !p)}
              onCollapse={() => setDeckFanned(false)}
              onRemove={(widgetId) => {
                // Local + bus: remove from this input AND publish detach so
                // every other mounted input drops the same card.
                setWidgetSnapshots((prev) => prev.filter((s) => s.widget_id !== widgetId));
                ContextBus.detach(widgetId);
              }}
              onClear={() => {
                clearDeck();
                setDeckFanned(false);
              }}
            />
          )}

          <ComposerAttachments
            chartImage={chartImage}
            onRemoveChartImage={onRemoveChartImage}
            files={attachedFiles}
            onRemoveFile={removeFile}
            onRetryFile={retryFile}
            isMobile={isMobile}
          />

          {/* Autocomplete dropdowns (above textarea). A closing menu keeps
              the list it last showed through its exit: the machines empty
              their lists the moment they close. */}
          <AnimatePresence>
            {mentionsOpen && (
              <MentionList key="mentions" listId={mentionListId} {...mentions.list} below={dropdownDirection === 'down'} />
            )}
            {slash.open && (
              <SlashCommandList
                key="slash"
                listId={slashListId}
                listRef={slash.listRef}
                commands={slash.filtered}
                activeIndex={slash.activeIndex}
                below={dropdownDirection === 'down'}
                onSelect={slash.selectCommand}
                onHover={slash.setActiveIndex}
              />
            )}
          </AnimatePresence>

          {/* Textarea, starting on the line the chips end on while it fits
              there: its basis grows with the draft until it takes a line of
              its own, where the text has the whole width to wrap in. */}
          <div className="relative flex flex-wrap items-start gap-x-2">
            <ComposerChips chips={chips} onRemove={removeMention} />
            <div
              className="relative min-w-0 flex-[1_1_5rem]"
              style={chips.length > 0 ? { flexBasis: message.includes('\n') ? '100%' : `max(5rem, ${message.length + 1}ch)` } : undefined}
            >
            <DraftTokenLayer
              text={message}
              tokens={draftTokens}
              mentions={inline}
              layerRef={tokenLayerRef}
              onQuotePress={handleQuotePress}
              onWheel={(e) => { if (textareaRef.current) textareaRef.current.scrollTop += e.deltaY; }}
              className={`font-content ${isMobile ? 'text-base' : 'text-sm'} leading-relaxed transition-opacity ${isListening ? 'opacity-20' : 'opacity-100'}`}
            />
            {offered && (
              <ComposerSuggestion
                id={suggestionId}
                text={offered}
                onAccept={acceptSuggestion}
                className={cn('font-content', isMobile ? 'text-base' : 'text-sm', 'leading-relaxed')}
              />
            )}
            <textarea
              ref={textareaRef}
              value={message}
              onChange={handleChange}
              onCopy={handleCopy}
              onCut={handleCopy}
              onPaste={handleTextareaPaste}
              onKeyDown={handleKeyDown}
              onSelect={handleSelect}
              onBlur={handleBlur}
              onScroll={(e) => { if (tokenLayerRef.current) tokenLayerRef.current.scrollTop = e.currentTarget.scrollTop; }}
              onCompositionStart={() => {
                // Terminate voice input if IME starts
                if (isListening) {
                  stopListening();
                }
              }}
              // Named apart from the placeholder, which says what state the
              // thread is in and is empty while listening.
              aria-label={t("chatView:chat.composer.messageLabel")}
              aria-describedby={offered ? suggestionId : undefined}
              aria-autocomplete="list"
              aria-controls={menuId}
              aria-activedescendant={chosenRow >= 0 ? `${menuId}-${chosenRow}` : undefined}
              placeholder={isListening || offered || chips.length > 0 ? "" : (placeholder ?? t(mentionsFiles ? FILES_PLACEHOLDER[capabilities.placeholderKey] : capabilities.placeholderKey))}
              className={`relative font-content w-full bg-transparent border-0 text-(--color-text-primary) ${isMobile ? 'text-base' : 'text-sm'} placeholder:text-(--color-text-tertiary) resize-none overflow-y-auto leading-relaxed block transition-opacity ${isListening ? 'opacity-20' : 'opacity-100'}`}
              rows={minRows}
              disabled={disabled}
              style={{ minHeight: `${minRows * 1.5}em` }}
            />
            </div>
          </div>

          {/* Action Bar */}
          <div className="flex gap-2 w-full items-center">
            {/* Left Tools — min-width:auto (no min-w-0) on purpose: the group's
                min-content floor makes the RIGHT group absorb any over-squeeze
                (model label truncates) instead of the groups overlapping. */}
            <div className="relative flex-1 flex items-center shrink gap-1">
              {/* Attach Button */}
              <button
                onClick={(e) => { e.stopPropagation(); fileInputRef.current?.click(); }}
                disabled={disabled}
                className="press inline-flex flex-none items-center justify-center h-8 w-8 rounded-lg text-(--color-icon-muted) hover:text-(--color-text-muted) hover:bg-foreground/5"
                type="button"
                aria-label={t('chatView:chat.composer.attachFile')}
              >
                <Plus className="w-4 h-4" />
              </button>

              {/* Token Usage Ring */}
              {ringSlot && (
                <TokenUsageRing tokenUsage={usageCounted ? tokenUsage : null} threadId={threadId} summary={summary} />
              )}

              {/* Chart Capture (trading only) */}
              {onCaptureChart && (
                <button
                  onClick={(e) => { e.stopPropagation(); onCaptureChart(); }}
                  className="press inline-flex flex-none items-center justify-center h-8 w-8 rounded-lg text-(--color-icon-muted) hover:text-(--color-text-muted) hover:bg-foreground/5"
                  type="button"
                  title={t('chatView:chat.composer.attachChart')}
                  aria-label={t('chatView:chat.composer.captureChart')}
                >
                  <ChartCandlestick className="w-4 h-4" />
                </button>
              )}

              {/* Foldable toggles — whatever fits, in priority order */}
              {inlineItems.map((item) => (
                <React.Fragment key={item.id}>{item.inline({})}</React.Fragment>
              ))}

              {foldedItems.length > 0 && (
                <ToolbarOverflowMenu
                  items={foldedItems}
                  side={dropdownDirection === 'down' ? 'bottom' : 'top'}
                  container={isMobile ? chatContainer : undefined}
                  triggerRef={overflowRef}
                  onOpenChange={setOverflowOpen}
                />
              )}
              <NoticePopover
                notice={notices?.subagents ?? null}
                anchorRef={subagentsAnchor}
                blocked={overflowOpen}
                align="start"
                side={dropdownDirection === 'down' ? 'bottom' : 'top'}
              />

              {/* Measured where it paints, for the fold's last resort. The
                  gap before it moves inside (its own cancelled, its child's
                  margin in its place), so an absent or hidden status takes
                  no room and the measured width is the whole cost. */}
              <span ref={statusRef} className="-ml-1 flex flex-none items-center *:ml-1">{toolbarStatus}</span>

              {/* Hidden measure row — the SAME components rendered geometry-only
                  (no handlers, menus, or aria state), so the fold budget can
                  never drift from what actually paints. */}
              <div
                ref={measureRowRef}
                aria-hidden
                className="invisible pointer-events-none absolute top-0 left-[-9999px] flex items-center gap-1 whitespace-nowrap"
              >
                {toolbarItems.filter((i) => i.visible).map((item) => (
                  <span key={item.id} data-measure={item.id}>{item.inline({ measureOnly: true })}</span>
                ))}
                <span data-measure="model">
                  <ModelTriggerMeasure selectedModel={pillModel} metadata={modelMetadata} reasoningEffort={resolvedEffort} />
                </span>
                <span data-measure="modelFloor">
                  <ModelTriggerMeasure selectedModel={pillModel} metadata={modelMetadata} floor />
                </span>
              </div>
            </div>

            {/* Right Tools */}
            <div className="flex flex-row items-center min-w-0 gap-1">
              {!modelHidden && <ChatInputModelMenu
                selectedModel={pillModel}
                {...list}
                recent={recentModels}
                onSelectModel={handlePickModel}
                dropdownDirection={dropdownDirection}
                container={chatContainer}
                draftRef={textareaRef}
                disabled={modelsLoading}
                nameHidden={fold.nameHidden}
                levelHidden={fold.levelHidden}
                notice={notices?.model ?? null}
                tuning={modelTuning}
              />}
              {/* Voice input, when enabled in settings. */}
              {micReserved && (
                <VoiceButton
                  listening={isListening}
                  hidden={isLoading}
                  disabled={disabled}
                  onToggle={toggleListening}
                />
              )}
              {/* Also beside Stop: Enter steering a running turn waits on the files too. */}
              {filesHold && uploadsHold && <FilesHoldHint uploading={uploadingCount} failed={failedCount} />}
              <SendStopButton
                running={(isLoading || isCompacting) && !(startsSideChat && canSend)}
                canSend={canSend}
                onSend={handleSend}
                onStop={onStop}
              />
            </div>
          </div>
        </div>
      </div>

      <DropOverlay active={isDragging} />

      {/* Hidden File Input */}
      <input
        ref={fileInputRef}
        type="file"
        multiple
        className="hidden"
        onChange={(e) => {
          if (e.target.files) handleFiles(e.target.files);
          e.target.value = '';
        }}
      />
    </div>
  );
}

// Memoized: ChatView re-renders on every streamed chunk, and without the memo
// the whole composer subtree (model menu, attachment deck, autocomplete) rides
// along. Effective only while ChatView keeps the callback props identity-stable
// (latest-ref pattern there) — keystrokes stay internal state either way.
export default React.memo(ChatInput);
