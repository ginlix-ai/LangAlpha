import { useCallback, useContext, useEffect, useEffectEvent, useRef, useState, useSyncExternalStore } from 'react';
import { useLocation } from 'react-router';
import { useQueryClient } from '@tanstack/react-query';
import { TranscriptDisplayContext, useTranscriptDisplay } from '@/lib/transcriptDisplay';
import { isImeComposing } from '@/lib/ime';
import { focusOnOpen } from '@/lib/inputModality';
import { onScreenKeyboardUp } from '@/lib/visualViewport';
import { queryKeys } from '@/lib/queryKeys';
import { useTranslation } from 'react-i18next';
import { ArrowUp, MessageCircleDashed, MessageSquarePlus, Square, Trash2, X } from 'lucide-react';
import type { ContextPayload } from '@/components/ui/chat-input.types';
import { currentShare, forgetShared, undoReturnedShares } from '../../hooks/utils/sideChatBookmarks';
import { toast } from '@/components/ui/use-toast';
import { ErrorBanner } from '@/components/ui/error-banner';
import { useStableActions } from '@/hooks/useStableActions';
import { useSharedThreadView } from '../../hooks/useSharedThreadView';
import { useCardState } from '../../hooks/useCardState';
import { useThreadCommands } from '../../hooks/useCommands';
import { ThreadCommandsContext } from '../commands/threadCommandsContext';
import { SubagentTelemetryContext, useTaskTelemetry } from '../SubagentTelemetryContext';
import { WorkflowRunContext } from '../WorkflowRunContext';
import { useChatMessages } from '../../hooks/useChatMessages';
import { DispatchStatusProvider } from '../../hooks/useAnalystDispatchStatus';
import { deleteThread, getSideChatContext, missingThreadShares, startSideChat, type SideChatSummary } from '../../utils/api';
import type { OpenFileHandler } from '../../utils/fileLocation';
import { useThreadDeleteConfirm } from '../threadDeleteAction';
import { LiveMessageList } from '../MessageList';
import { SharedThreadContext } from '../messageList/SharedThreadContext';
import { MessageActionsProvider } from '../messageList/MessageActionsContext';
import { useStreamFollow } from '../chatView/transcriptFollow';
import { useComputerHold } from '../chatView/useComputerHold';
import { OlderHistoryRow } from '../chatView/OlderHistoryRow';
import { useHistoryBackfill } from '../chatView/useHistoryBackfill';
import { HistoryFloor } from '../chatView/HistoryFloor';
import { useTurnJump } from '../chatView/useTurnJump';
import { useArrival } from '../../hooks/useArrival';
import { readSideFind } from '../../utils/findRoute';
import { sideChatReferencePrefix } from '@/components/ui/chat-input.wire';
import { rememberSideDraft, SideChatParent } from './sideChat';
import type { SideChatSession, SideFileArtifact } from './sideChat';

interface Props {
  onOpenFile?: OpenFileHandler;
  onFileArtifact?: SideFileArtifact;
  side: SideChatSession;
  parentId: string | null;
  onAddContext?: ((context: ContextPayload) => void) | null;
  active: boolean;
  title: string;
  onCreated: (threadId: string) => void;
  onDeleted: () => void;
}

export default function SideChatPane({ onCreated, ...props }: Props) {
  const { side, active } = props;
  const { t } = useTranslation();
  const [id, setId] = useState<string>();
  const [failed, setFailed] = useState(false);
  const [attempt, setAttempt] = useState(0);
  const created = useEffectEvent(onCreated);
  useEffect(() => {
    let current = true;
    void side.open(startSideChat).then((threadId) => {
      if (!current) return;
      created(threadId);
      setId(threadId);
    }, () => { if (current) setFailed(true); });
    return () => { current = false; };
  }, [side, attempt]);

  return (
    <div hidden={!active} className="h-full min-h-0 w-full" data-side-chat={id}>
      {id ? <Conversation {...props} threadId={id} /> : (
        <div role="status" className="space-y-3 p-4 text-sm text-(--color-text-secondary)">
          {failed ? <>
            <p>{t('sideChat:failure')}</p>
            <p className="whitespace-pre-wrap break-words">{side.initialMessage}</p>
            <button type="button" className="tap-target underline" onClick={() => { setFailed(false); setAttempt((n) => n + 1); }}>
              {t('common.retry')}
            </button>
          </> : t('common.loading')}
        </div>
      )}
    </div>
  );
}

function Conversation({ threadId, side, active, title, onDeleted, parentId, onAddContext, onOpenFile, onFileArtifact }: Omit<Props, 'onCreated'> & { threadId: string }) {
  const { t } = useTranslation();
  const parent = useContext(SideChatParent);
  const { requestDelete, dialog } = useThreadDeleteConfirm('side-chat');
  const queryClient = useQueryClient();
  const updateSideChats = (change: 'sent' | 'deleted') => {
    if (!parentId) return;
    const queryKey = queryKeys.threads.sideChats(parentId);
    // Titles come from the first question. A follow-up in the most recent
    // chat changes neither its title nor its position in the list.
    if (change === 'sent' && queryClient.getQueryData<SideChatSummary[]>(queryKey)?.[0]?.thread_id === threadId) return;
    // A fetch started before the send or delete may still be in flight.
    void queryClient.cancelQueries({ queryKey });
    if (change === 'deleted') {
      queryClient.setQueryData<SideChatSummary[]>(queryKey, (rows) => rows?.filter((row) => row.thread_id !== threadId));
    }
    void queryClient.invalidateQueries({ queryKey });
  };
  const [reader] = useState(() => Symbol());
  const mode = useSyncExternalStore(side.subscribe, () => side.modeFor(reader));
  const mounted = useRef<typeof side | null>(null);
  const profileWritten = useRef(false);
  const flushProfile = useCallback(() => {
    if (!profileWritten.current) return;
    profileWritten.current = false;
    void queryClient.invalidateQueries({ queryKey: queryKeys.user.me() });
    void queryClient.invalidateQueries({ queryKey: queryKeys.user.preferences() });
  }, [queryClient]);
  const batchingProfile = useRef(false);
  const save = () => {
    if (parentId) rememberSideDraft(queryClient, parentId, { chatId: `side:${threadId}`, title, sideChat: side });
  };
  const display = useTranscriptDisplay();
  const { cards, updateSubagentCard, clearSubagentCards } = useCardState();
  const chat = useChatMessages(side.workspaceId, threadId, {
    updateSubagentCard,
    clearSubagentCards,
    onFileArtifact: (event) => {
      onFileArtifact?.(event, profileWritten);
      if (!batchingProfile.current) flushProfile();
    },
    sideChat: {
      mode,
      onAccepted: (key) => { side.accepted(key, reader); save(); updateSideChats('sent'); },
      onReturnedSteering: (returned) => {
        side.returnSteering(returned);
        save();
      },
      onRefused: (key) => side.refused(key),
    },
  });
  useThreadCommands(threadId, active && chat.messages.length > 0);
  const { subagentTelemetry, resolveWorkflowRun } = useTaskTelemetry(cards, chat);
  const { isLoading, isLoadingHistory, pendingInterrupt, messageError } = chat;
  // Stop or unmount can end batching before the last file event.
  useEffect(() => {
    if (!isLoading) return;
    batchingProfile.current = true;
    return () => {
      batchingProfile.current = false;
      flushProfile();
    };
  }, [isLoading, flushProfile]);
  const { view, othersTurn } = useSharedThreadView(side.workspaceId, chat.messages, isLoading, pendingInterrupt);
  const computerHold = useComputerHold({ threadId, workspaceId: side.workspaceId, chat, shared: view, othersTurn: !!othersTurn });
  const awaitingAdmission = useSyncExternalStore(side.subscribe, () => side.awaitingAdmission);
  const upload = useSyncExternalStore(side.subscribe, () => side.upload);
  const files = useSyncExternalStore(side.subscribe, () => side.openingFiles);
  const retryMessage = useSyncExternalStore(side.subscribe, () => side.retryMessage);
  const draft = useSyncExternalStore(side.subscribe, () => side.visibleDraft(awaitingAdmission));
  const updateDraft = (text: string) => {
    const changed = !!side.draft !== !!text;
    side.saveDraft(text);
    if (changed) save();
  };
  const [sharing, setSharing] = useState(false);
  const [notice, setNotice] = useState('');
  const pending = useRef<AbortController | null>(null);
  const canAttach = !!onAddContext && !!parentId;
  useEffect(() => () => pending.current?.abort(), [parentId, threadId, active, canAttach]);
  const attach = async () => {
    if (!parentId || !onAddContext) return;
    const request = new AbortController();
    pending.current = request;
    const deadline = window.setTimeout(() => request.abort(new DOMException('Timed out', 'TimeoutError')), 30_000);
    setSharing(true);
    setNotice('');
    try {
      // A parent send may settle during this read. Only attach a range
      // prepared against the current bookmark, including its branch.
      const missing = new Set<string>();
      const readBookmark = () => currentShare(parentId, threadId, request.signal, missing);
      const read = () => parent ? parent.readShare(threadId, request.signal, readBookmark,
        (keys) => missingThreadShares(parentId, keys, request.signal)) : readBookmark();
      let { after, branch, shareKeys } = await read();
      // Storage can be full. Honor the server's rollback for this attempt
      // even when the browser cannot persist it for the next one.
      let context;
      for (;;) {
        // Validate the whole shared prefix against one server snapshot.
        context = await getSideChatContext(parentId, threadId, after, request.signal, shareKeys);
        request.signal.throwIfAborted();
        if (context.kind === 'not_shared') {
          for (const key of context.missing) missing.add(key);
          await undoReturnedShares(parentId, new Set(context.missing), { signal: request.signal });
        }
        const current = await read();
        request.signal.throwIfAborted();
        if (current.after === after && current.branch === branch && current.shareKeys.join() === shareKeys.join()) {
          if (context.kind === 'not_shared') throw new Error('Could not restore bookmark');
          break;
        }
        ({ after, branch, shareKeys } = current);
      }
      if (context.kind === 'no_new_turns') {
        setNotice(t('sideChat:noNew'));
        return;
      }
      const { from_turn: first, to_turn: last, bookmark } = context;
      const turns = first === last ? String(last) : `${first}–${last}`;
      const snippet = context.kind === 'quote'
        ? `Quoted side chat for context only.\n${context.text}`
        : `${sideChatReferencePrefix(threadId)}--from-turn ${first} --to-turn ${last} --through ${bookmark}`;
      onAddContext({
        kind: 'chip', source: 'side-chat', parentId, sideId: threadId, bookmark, throughTurn: last, after, snippet,
        branch, reset: !!after && first === 1, resetPrefixes: context.reset_prefixes ?? undefined,
        label: t(first === last ? 'sideChat:attachment' : 'sideChat:range', { title, turns }),
      });
      // On mobile the panel is hidden as soon as the draft is revealed.
      const description = [
        context.kind === 'quote' && t('sideChat:quoted'),
        context.more && t('sideChat:more'),
      ].filter(Boolean).join(' ');
      if (description) toast({ description });
    } catch (error) {
      if (!request.signal.aborted || request.signal.reason?.name === 'TimeoutError') {
        const tooLong = (error as { response?: { status: number } }).response?.status === 413;
        setNotice(t(tooLong ? 'sideChat:tooLong' : 'sideChat:attachError'));
      }
    } finally {
      window.clearTimeout(deadline);
      if (pending.current === request) {
        pending.current = null;
        setSharing(false);
      }
    }
  };
  const [box, setBox] = useState<HTMLDivElement | null>(null);
  const [content, setContent] = useState<HTMLDivElement | null>(null);
  const input = useRef<HTMLTextAreaElement>(null);
  const { holdPlace, reveal } = useStreamFollow(box, content, { live: isLoading, loading: isLoadingHistory });
  const { snapshot, load, backfill } = chat.olderHistory;
  const getRoot = useCallback(() => box, [box]);
  const visible = active && !!box && !isLoadingHistory;
  useHistoryBackfill({ snapshot, ready: visible, backfill, place: holdPlace });
  // A search's hit in this chat, which the address holds beside its parent's.
  const { jump, drop, openWork } = useTurnJump({
    isActive: active, ready: visible, messages: chat.messages, status: snapshot.status, load, place: holdPlace, reveal, scrollRoot: getRoot,
  });
  const { search } = useLocation();
  useArrival(active, () => {
    const asked = readSideFind(search);
    if (asked?.threadId === threadId && asked.turn !== null) jump({ target: asked.turn, match: asked });
    // Back to the chat as it was before a hit leaves no marks of one.
    else drop();
  });
  const sendOpening = useEffectEvent(chat.handleSendMessage);
  useEffect(() => {
    mounted.current = side;
    const detach = side.attach(sendOpening);
    return () => { mounted.current = null; detach(); };
  }, [side]);
  const sendFromPane = (message: string, retry = false) => side.send(chat.handleSendMessage, message, () => mounted.current === side, retry);
  useEffect(() => {
    if (active) focusOnOpen(input.current, { preventScroll: true });
  }, [active]);
  const actions = useStableActions({
    onOpenFile,
    onRetry: () => chat.handleRetry(side.tuning),
    onAnswerQuestion: chat.handleAnswerQuestion,
    onSkipQuestion: chat.handleSkipQuestion,
    onApproveCreateWorkspace: chat.handleApproveCreateWorkspace,
    onRejectCreateWorkspace: chat.handleRejectCreateWorkspace,
    onApproveStartQuestion: chat.handleApproveStartQuestion,
    onRejectStartQuestion: chat.handleRejectStartQuestion,
    onApproveAnalyst: chat.handleApproveAnalyst,
    onRejectAnalyst: chat.handleRejectAnalyst,
    onApproveSecretaryAction: chat.handleApproveSecretaryAction,
    onRejectSecretaryAction: chat.handleRejectSecretaryAction,
    onResumeCreditPause: chat.handleResumeCreditPause,
    onApproveToolCall: chat.handleApproveToolCall,
    onRejectToolCall: chat.handleRejectToolCall,
  });
  const ready = !awaitingAdmission && upload !== 'pending' && !isLoading && !isLoadingHistory && !pendingInterrupt && !!draft.trim();
  const stop = async () => {
    side.stopOpening();
    side.pendingStops++;
    save();
    try {
      await chat.stopWorkflow();
    } finally {
      side.pendingStops--;
      save();
    }
  };
  const send = () => {
    if (!ready) return;
    setNotice('');
    void sendFromPane(draft);
    save();
  };
  return (
    <div className="flex h-full min-h-0 flex-col">
      <div className="flex items-center gap-2 px-4 py-2 pointer-coarse:min-h-11 pointer-coarse:gap-3 text-xs text-(--color-text-tertiary)">
        <MessageCircleDashed size={15} />{t('sideChat:notice')}
        <span className="flex-1" />
        {canAttach && (
          <button type="button" className="tap-target inline-flex shrink-0 items-center gap-1 rounded px-1.5 py-1 font-medium text-(--color-text-secondary) hover:bg-(--color-border-muted) disabled:opacity-40"
            disabled={sharing || isLoading || isLoadingHistory || !!pendingInterrupt || !chat.messages.length}
            onClick={() => void attach()}>
            <MessageSquarePlus size={14} />{t('sideChat:add')}
          </button>
        )}
        <button type="button" className="tap-target rounded p-1 hover:bg-(--color-border-muted) disabled:opacity-40"
          aria-label={t('sideChat:delete')} disabled={awaitingAdmission || isLoading || isLoadingHistory}
          title={t(isLoading ? 'sideChat:busy' : 'sideChat:delete')}
          onClick={() => requestDelete(threadId, title, async () => {
            await deleteThread(threadId);
            pending.current?.abort();
            parent?.composer.current?.removeSideReference(threadId);
            if (parentId) forgetShared(parentId, threadId);
            side.deleted = true;
            save();
            updateSideChats('deleted');
            onDeleted();
          })}>
          <Trash2 size={15} />
        </button>
      </div>
      {upload === 'failed' && !!files?.length && <ErrorBanner error={t('chatView:chat.composer.attachment.failed')} />}
      {retryMessage && !isLoading && (
        <div className="mx-4 flex items-center gap-3 text-sm">
          <span className="max-h-24 min-w-0 flex-1 overflow-auto whitespace-pre-wrap break-words">{retryMessage}</span>
          <button type="button" className="tap-target shrink-0 font-medium"
            onClick={() => void sendFromPane(retryMessage, true)}>
            {t('common.retry')}
          </button>
        </div>
      )}
      {notice && <div role="status" className="px-4 pb-2 text-xs text-(--color-text-secondary)">{notice}</div>}
      {dialog}
      <div ref={setBox} className="min-h-0 flex-1 overflow-auto overscroll-contain">
        <HistoryFloor history={snapshot}>
          <div ref={setContent} className="mx-auto w-full max-w-3xl p-4">
            <OlderHistoryRow getRoot={getRoot} status={snapshot.status}
              canLoad={visible && snapshot.status === 'idle'} onLoad={() => void load(holdPlace)} />
            {chat.messages.length > 0 || isLoading || isLoadingHistory ? (
              <MessageActionsProvider actions={actions}>
                <DispatchStatusProvider>
                  {/* The fork runs as a regular thread even when its parent is a bot. */}
                  <TranscriptDisplayContext value={display.bot ? { ...display, bot: null } : display}>
                    <SharedThreadContext value={view}>
                      <SubagentTelemetryContext value={subagentTelemetry}>
                        <WorkflowRunContext value={resolveWorkflowRun}>
                          <ThreadCommandsContext value={threadId}>
                            <LiveMessageList store={chat.liveMessages} isLoading={isLoading} isLoadingHistory={isLoadingHistory} openWork={openWork}
                              holding={computerHold.holding} awaitsComputer={computerHold.awaitsComputer} />
                          </ThreadCommandsContext>
                        </WorkflowRunContext>
                      </SubagentTelemetryContext>
                    </SharedThreadContext>
                  </TranscriptDisplayContext>
                </DispatchStatusProvider>
              </MessageActionsProvider>
            ) : !chat.historyLoadFailed && <p className="text-sm text-(--color-text-secondary)">{side.initialMessage || t('sideChat:empty')}</p>}
            {computerHold.notice && <div className="pt-3">{computerHold.notice}</div>}
            {messageError && <ErrorBanner error={messageError} reportThreadId={threadId} />}
            {chat.historyLoadFailed && !isLoadingHistory && !isLoading && (
              <button type="button" className="tap-target text-sm underline" onClick={chat.retryHistory}>
                {t('common.retry')}
              </button>
            )}
          </div>
        </HistoryFloor>
      </div>
      {!awaitingAdmission && !isLoading && upload !== 'pending' && !!files?.length && (
        <ul className="mx-3 mb-1 flex max-h-28 shrink-0 flex-wrap gap-2 overflow-auto">
          {files.map((file, index) => (
            <li key={index} className="flex max-w-full items-center gap-2 rounded-lg border border-(--color-border-muted) bg-(--color-bg-elevated) pl-2 text-xs">
              <span className="truncate">{file.name}</span>
              <button type="button" className="tap-target grid size-7 shrink-0 place-items-center pointer-coarse:size-11"
                aria-label={`${t('chatView:chat.composer.remove')} ${file.name}`}
                onClick={() => { side.removeOpeningFile(index); save(); }}>
                <X size={14} />
              </button>
            </li>
          ))}
        </ul>
      )}
      <div className="mx-3 mb-3 flex items-end gap-2 rounded-2xl border border-(--color-border-muted) p-2">
        <textarea ref={input} rows={2} value={draft} placeholder={t('sideChat:placeholder')}
          aria-label={t('sideChat:placeholder')} className="owns-its-edge min-w-0 flex-1 resize-none bg-transparent p-1 text-sm"
          onChange={(event) => updateDraft(event.target.value)}
          onKeyDown={(event) => {
            if (event.key !== 'Enter' || isImeComposing(event)) return;
            if (event.metaKey || event.ctrlKey) {
              event.preventDefault();
              const field = event.currentTarget;
              field.setRangeText('\n', field.selectionStart, field.selectionEnd, 'end');
              updateDraft(field.value);
            } else if (!event.shiftKey && !onScreenKeyboardUp()) {
              event.preventDefault();
              send();
            }
          }} />
        <button type="button" disabled={!isLoading && !ready}
          className="tap-target grid size-8 shrink-0 place-items-center rounded-full bg-(--color-text-primary) text-(--color-bg-page) disabled:opacity-35"
          aria-label={isLoading ? t('chatView:chat.stop') : t('sideChat:send')}
          onPointerDown={(event) => {
            // Blurring can move the button between pointer down and click.
            if (document.activeElement === input.current && onScreenKeyboardUp()) event.preventDefault();
          }}
          onClick={isLoading ? stop : send}>
          {isLoading ? <Square size={13} fill="currentColor" /> : <ArrowUp size={17} />}
        </button>
      </div>
    </div>
  );
}
