import { render, screen, fireEvent, act, waitFor } from '@testing-library/react';
import { MemoryRouter, Routes, Route, useLocation } from 'react-router';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

// --- Hoisted fixtures referenced inside vi.mock factories ---

// One spy per chat-engine handler so we can assert the panel forwards the SAME
// function the hook returns. The original bug was that the HITL handlers weren't
// forwarded at all (dead Accept/Decline buttons); the parity pass also wires the
// message-action + stop + action-command handlers.
const h = vi.hoisted(() => ({
  messages: [{ id: 'm1', role: 'assistant' }],
  handleSendMessage: vi.fn(),
  handleAnswerQuestion: vi.fn(),
  handleSkipQuestion: vi.fn(),
  handleApproveCreateWorkspace: vi.fn(),
  handleRejectCreateWorkspace: vi.fn(),
  handleApproveStartQuestion: vi.fn(),
  handleRejectStartQuestion: vi.fn(),
  handleApproveAnalyst: vi.fn(),
  handleRejectAnalyst: vi.fn(),
  handleApproveSecretaryAction: vi.fn(),
  handleRejectSecretaryAction: vi.fn(),
  handleResumeCreditPause: vi.fn(),
  handleEditMessage: vi.fn(),
  handleRegenerate: vi.fn(),
  handleRetry: vi.fn(),
  handleThumbUp: vi.fn(),
  handleThumbDown: vi.fn(),
  feedbackByTurn: { 0: { rating: 'thumbs_up' } } as Record<number, unknown>,
  insertNotification: vi.fn(),
  setIsCompacting: vi.fn(),
  stopWorkflow: vi.fn(),
  isLoading: false, // set per-test while a turn streams
  threadId: 'thread-xyz', // mutated per-test to exercise the new-chat case
  pendingInterrupt: null as unknown, // mutated per-test to exercise input gating
  preferences: null as unknown, // the user's preferences, set per-test
  nextSummary: null as unknown, // what the next send summarizes first, set per-test
  setNextSummaryFor: vi.fn(),
  olderStatus: 'end', // 'idle' while the thread has turns not loaded yet
  loadOlder: vi.fn(),
  backfill: vi.fn(),
}));

// API spies — compaction calls straight into the ChatAgent api module. (Stop is
// owned by the hook's stopWorkflow, mocked via `h`, since #273 retired the
// soft-interrupt endpoint in favor of a client-side hard cancel.)
const api = vi.hoisted(() => ({
  summarizeThread: vi.fn().mockResolvedValue({ original_message_count: 3 }),
  offloadThread: vi.fn().mockResolvedValue({ offloaded_args: 1, offloaded_reads: 2 }),
  getWorkspace: vi.fn().mockResolvedValue({ workspace_id: 'ws-1', name: 'Workspace 1' }),
}));

// Capture the props MarketChatPanel hands to MessageList + ChatInput.
const ml = vi.hoisted(() => ({
  props: null as Record<string, unknown> | null,
  actions: null as Record<string, unknown> | null,
  folders: null as { dirName?: string | null; previousDirNames?: readonly string[] | null } | null,
}));
const ci = vi.hoisted(() => ({ props: null as Record<string, unknown> | null }));

vi.mock('@/hooks/usePreferences', () => ({
  usePreferences: () => ({ preferences: h.preferences, isLoading: false, isLoaded: true }),
}));

vi.mock('@/pages/ChatAgent/hooks/useChatMessages', () => ({
  // A spy, so a test can read the scope the panel hands the chat engine.
  useChatMessages: vi.fn(() => ({
    messages: h.messages, // non-empty → MessageList renders
    liveMessages: { get: () => h.messages, set: () => {}, subscribe: () => () => {} },
    isLoading: h.isLoading,
    isLoadingHistory: false,
    messageError: null,
    threadId: h.threadId,
    threadModels: {},
    handleSendMessage: h.handleSendMessage,
    stopWorkflow: h.stopWorkflow,
    watchCommentSends: () => () => {},
    getSubagentHistory: vi.fn(),
    handleAnswerQuestion: h.handleAnswerQuestion,
    handleSkipQuestion: h.handleSkipQuestion,
    handleApproveCreateWorkspace: h.handleApproveCreateWorkspace,
    handleRejectCreateWorkspace: h.handleRejectCreateWorkspace,
    handleApproveStartQuestion: h.handleApproveStartQuestion,
    handleRejectStartQuestion: h.handleRejectStartQuestion,
    handleApproveAnalyst: h.handleApproveAnalyst,
    handleRejectAnalyst: h.handleRejectAnalyst,
    handleApproveSecretaryAction: h.handleApproveSecretaryAction,
    handleRejectSecretaryAction: h.handleRejectSecretaryAction,
    handleResumeCreditPause: h.handleResumeCreditPause,
    pendingInterrupt: h.pendingInterrupt,
    hasActiveSubagents: false,
    turnStatus: { workspaceStarting: false, turnHeld: null, cliQueue: null },
    isCompacting: false,
    setIsCompacting: h.setIsCompacting,
    tokenUsage: null,
    nextSummary: h.nextSummary,
    forThread: (tid: string) => ({
      setNextSummary: (next: unknown) => h.setNextSummaryFor(tid, next),
      insertNotification: h.insertNotification,
      landCompaction: ({ notice, detail, nextSummary = null }: { notice: string; detail?: string; nextSummary?: unknown }) => {
        h.insertNotification(notice, 'info', detail);
        h.setNextSummaryFor(tid, nextSummary);
      },
    }),
    insertNotification: h.insertNotification,
    handleEditMessage: h.handleEditMessage,
    handleRegenerate: h.handleRegenerate,
    handleRetry: h.handleRetry,
    handleThumbUp: h.handleThumbUp,
    handleThumbDown: h.handleThumbDown,
    feedbackByTurn: h.feedbackByTurn,
    olderHistory: { snapshot: { status: h.olderStatus, aligned: false, hasAhead: false }, load: h.loadOlder, backfill: h.backfill },
  })),
}));

// The transcript action surface arrives through MessageActionsContext now, so
// the stand-in reads the provided value from inside the provider.
vi.mock('@/pages/ChatAgent/components/MessageList', async () => {
  const { useMessageActions } = await import('@/pages/ChatAgent/components/messageList/MessageActionsContext');
  const { useWorkspaceFolders } = await import('@/pages/ChatAgent/contexts/WorkspaceContext');
  function MessageListStub(props: Record<string, unknown>) {
    ml.props = props;
    ml.actions = useMessageActions() as unknown as Record<string, unknown>;
    ml.folders = useWorkspaceFolders();
    // Bubbles carry the markers a turn-end landing looks for.
    const messages = (props.messages ?? []) as Array<{ id: string; role: string }>;
    return (
      <div data-testid="message-list">
        {messages.map((m) => (
          <div key={m.id} data-message-id={m.id}>
            {m.role === 'assistant' && <p data-reply-start="" />}
          </div>
        ))}
      </div>
    );
  }
  function LiveMessageListStub({ store, ...props }: { store: { get: () => unknown } } & Record<string, unknown>) {
    return <MessageListStub messages={store.get()} {...props} />;
  }
  return { default: MessageListStub, LiveMessageList: LiveMessageListStub };
});

vi.mock('@/components/ui/chat-input', () => ({
  default: (props: Record<string, unknown>) => {
    ci.props = props;
    return <div data-testid="chat-input" />;
  },
}));

// The real hook, watched for the role the panel gives it.
vi.mock('@/pages/ChatAgent/hooks/useThreadModel', async (importActual) => {
  const actual = await importActual<typeof import('@/pages/ChatAgent/hooks/useThreadModel')>();
  return { ...actual, useThreadModel: vi.fn(actual.useThreadModel) };
});

vi.mock('@/pages/MarketView/components/MarketChatHistoryButton', () => ({
  default: () => <div data-testid="history-btn" />,
}));

vi.mock('@/pages/ChatAgent/utils/api', async (importActual) => ({
  ...(await importActual<Record<string, unknown>>()),
  getWorkspace: api.getWorkspace,
  getPreviewUrl: vi.fn().mockResolvedValue({ url: 'https://signed.example/' }),
  summarizeThread: api.summarizeThread,
  offloadThread: api.offloadThread,
}));

import MarketChatPanel from '../MarketChatPanel';
import { useChatMessages } from '@/pages/ChatAgent/hooks/useChatMessages';
import { useThreadModel } from '@/pages/ChatAgent/hooks/useThreadModel';
import { userLocalStorage } from '@/lib/userStorage';
import { setMarketThreadId } from '../../utils/threadPersistence';
import type { ComposerSend } from '@/components/ui/chat-input.types';
import type { ComposerNotices } from '@/components/ui/chat-input.notices';
import type { WidgetPrompts } from '@/pages/ChatAgent/utils/widgetPrompt';

type OnSend = (send: ComposerSend) => void;

/** What the composer hands over for a plain send, plus any slash commands. */
function composed(message: string, commands: unknown[] = []): ComposerSend {
  return { text: message, files: [], mentions: [], commands: commands as ComposerSend['commands'], message, modelOptions: { model: null, reasoningEffort: null, fastMode: null } };
}

type PanelProps = React.ComponentProps<typeof MarketChatPanel>;

/** The Chief of Staff, which runs in Home's row. */
const ALL: Partial<PanelProps> = { scope: 'all', activeWorkspaceId: 'home-ws' };

const baseProps: PanelProps = {
  symbol: 'AAPL',
  interval: '1day',
  scope: 'workspace',
  onScopeChange: vi.fn(),
  activeWorkspaceId: 'ws-1',
  workspaces: [{ workspace_id: 'ws-1', name: 'Workspace 1', is_home: false }],
  selectedWorkspaceId: 'ws-1',
  onWorkspaceChange: vi.fn(),
  chartImage: null,
  chartImageDesc: null,
  onCaptureChart: vi.fn(),
  onClearChartImage: vi.fn(),
  prefillMessage: '',
  onClearPrefill: vi.fn(),
  quickQueries: [],
  onQuickQuery: vi.fn(),
  onShuffleQueries: vi.fn(),
};

function Probe() {
  return <div data-testid="search">{useLocation().search}</div>;
}

function renderPanel(override: Partial<PanelProps> = {}, entry = '/market') {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const page = (props: Partial<PanelProps>) => (
    <>
      <MarketChatPanel {...baseProps} {...props} />
      <Probe />
    </>
  );
  const view = render(
    <QueryClientProvider client={qc}>
      <MemoryRouter initialEntries={[entry]}>
        <Routes>
          <Route path="/market" element={page(override)} />
          <Route path="/chat/t/:threadId" element={<div data-testid="chat-page" />} />
        </Routes>
      </MemoryRouter>
    </QueryClientProvider>,
  );
  const rerender = (next: Partial<PanelProps>) => view.rerender(
    <QueryClientProvider client={qc}>
      <MemoryRouter initialEntries={[entry]}>
        <Routes>
          <Route path="/market" element={page(next)} />
          <Route path="/chat/t/:threadId" element={<div data-testid="chat-page" />} />
        </Routes>
      </MemoryRouter>
    </QueryClientProvider>,
  );
  return { ...view, rerender };
}

// The transcript's scroll geometry. jsdom has no layout, so the panel's
// scroller reads a 400px viewport over `layout`, and the content's
// ResizeObserver fires when a test grows it.
const observers: { cb: ResizeObserverCallback; targets: Element[] }[] = [];
const scrollTo = vi.fn();

// The follow glides, one write per animation frame, so the frames are run by
// hand: `glide()` runs them until it has landed.
const frameQueue = new Map<number, FrameRequestCallback>();
let frameId = 0;
let frameClock = 0;
function glideOneFrame() {
  frameClock += 1000 / 60;
  const due = [...frameQueue.values()];
  frameQueue.clear();
  for (const cb of due) cb(frameClock);
}
function glide() {
  for (let i = 0; i < 240 && frameQueue.size; i++) {
    frameClock += 1000 / 60;
    const due = [...frameQueue.values()];
    frameQueue.clear();
    for (const cb of due) cb(frameClock);
  }
}

class CapturingResizeObserver {
  targets: Element[] = [];
  constructor(cb: ResizeObserverCallback) {
    observers.push({ cb, targets: this.targets });
  }
  observe(el: Element) {
    this.targets.push(el);
  }
  unobserve() {}
  disconnect() {}
}

function renderTranscript(override: Partial<PanelProps> = {}) {
  const view = renderPanel(override);
  const transcript = screen.getByTestId('message-list').parentElement!;
  // The scroller, around the floor that sits a short transcript at its bottom.
  const container = transcript.parentElement!.parentElement!;
  const observer = observers.find((o) => o.targets.includes(transcript))!;
  const layout = { top: 0, height: 0 };
  Object.defineProperties(container, {
    scrollTop: { get: () => layout.top, configurable: true },
    scrollHeight: { get: () => layout.height, configurable: true },
    clientHeight: { get: () => 400, configurable: true },
  });
  // A write moves the view at once; its scroll event comes with the next frame.
  scrollTo.mockImplementation(({ top: to }: ScrollToOptions) => {
    layout.top = Math.max(0, Math.min(to!, layout.height - 400));
  });
  const grow = (to: number) => {
    layout.height = to;
    observer.cb([{ contentRect: { height: to } } as ResizeObserverEntry], {} as ResizeObserver);
  };
  const nextFrame = () => fireEvent.scroll(container);
  const userScroll = (to: number) => {
    layout.top = to;
    fireEvent.scroll(container);
  };
  return { ...view, container, layout, grow, nextFrame, userScroll };
}

/** A settled thread opened at its end, which the reader scrolls up to reread. */
function scrolledUpReader() {
  const kit = renderTranscript();
  kit.grow(1000);
  kit.nextFrame();
  kit.userScroll(200);
  scrollTo.mockClear();
  return kit;
}

describe('MarketChatPanel', () => {
  beforeEach(() => {
    h.threadId = 'thread-xyz';
    h.pendingInterrupt = null;
    h.isLoading = false;
    h.messages = [{ id: 'm1', role: 'assistant' }];
    h.preferences = null;
    h.nextSummary = null;
    ml.props = null;
    ml.actions = null;
    ml.folders = null;
    ci.props = null;
    localStorage.clear();
  });
  afterEach(() => vi.clearAllMocks());

  it('holds a preview received while hidden until chat reopens', async () => {
    const { rerender } = renderPanel({ hidden: true });
    const onPreview = vi.mocked(useChatMessages).mock.lastCall![2]?.onPreviewUrl;
    act(() => onPreview?.({ port: 8080, title: 'Chart preview', url: 'https://example.com/' }));
    expect(screen.queryByRole('dialog')).toBeNull();
    rerender({ hidden: false });
    expect(await screen.findByRole('dialog')).toHaveTextContent('Chart preview');
  });

  describe('transcript scrolling', () => {
    const originalScrollTo = HTMLElement.prototype.scrollTo;
    beforeEach(() => {
      observers.length = 0;
      frameQueue.clear();
      vi.stubGlobal('ResizeObserver', CapturingResizeObserver);
      vi.stubGlobal('requestAnimationFrame', (cb: FrameRequestCallback) => {
        frameQueue.set(++frameId, cb);
        return frameId;
      });
      vi.stubGlobal('cancelAnimationFrame', (id: number) => { frameQueue.delete(id); });
      HTMLElement.prototype.scrollTo = scrollTo as HTMLElement['scrollTo'];
    });
    afterEach(() => {
      HTMLElement.prototype.scrollTo = originalScrollTo;
      vi.unstubAllGlobals();
    });

    it('follows a streaming reply, lets a reader scroll away from it, and stops when the turn ends', () => {
      h.isLoading = true;
      const { rerender, container, layout, grow, nextFrame, userScroll } = renderTranscript();

      // Opening on the end is not motion: it lands at once.
      grow(1000);
      expect(scrollTo).toHaveBeenLastCalledWith({ top: 600 });
      nextFrame();

      // Growth is glided after, over frames rather than in one step.
      grow(1100);
      glideOneFrame();
      expect(layout.top).toBeGreaterThan(600);
      expect(layout.top).toBeLessThan(700);
      // A chart lands mid-glide: the glide goes on to the new end.
      layout.height = 1400;
      nextFrame();
      grow(1400);
      glide();
      expect(layout.top).toBe(1000);
      nextFrame();

      // A notch up, still inside the band a downward scroll rejoins at.
      scrollTo.mockClear();
      userScroll(990);
      grow(1500);
      glide();
      expect(scrollTo).not.toHaveBeenCalled();

      userScroll(1050);
      grow(1600);
      glide();
      expect(layout.top).toBe(1200);

      // A notch up while the glide is still under way.
      grow(1700);
      glideOneFrame();
      scrollTo.mockClear();
      userScroll(layout.top - 10);
      glide();
      expect(scrollTo).not.toHaveBeenCalled();

      // Back at the end, the turn settles with one more line, followed from
      // the commit that ends it.
      userScroll(1300);
      layout.height = 1750;
      h.isLoading = false;
      rerender({ quickQueries: [] });
      glide();
      expect(layout.top).toBe(1350);
      nextFrame();

      // The reply's actions and the text the typewriter still held land
      // after the turn has ended, and are followed too.
      grow(1750);
      grow(1800);
      glide();
      expect(layout.top).toBe(1400);
      nextFrame();

      // A row the reader opens at the end of the settled turn stays where it
      // opened.
      scrollTo.mockClear();
      fireEvent.pointerDown(container);
      grow(2000);
      glide();
      expect(scrollTo).not.toHaveBeenCalled();
    });

    it('stops following the end of a turn once the transcript has been quiet', () => {
      // The settle window's timers only: the frames stay the test's own.
      vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
      try {
        h.isLoading = true;
        const { rerender, layout, grow, nextFrame } = renderTranscript();
        grow(1000);
        nextFrame();
        layout.height = 1100;
        h.isLoading = false;
        rerender({ quickQueries: [] });
        nextFrame();

        glide();
        scrollTo.mockClear();
        act(() => { vi.advanceTimersByTime(1600); });
        grow(1100);
        grow(1300);
        glide();
        expect(scrollTo).not.toHaveBeenCalled();
      } finally {
        vi.useRealTimers();
      }
    });

    it('takes a reader who scrolled up to the end when they send, and follows the reply', () => {
      const { rerender, layout, grow, nextFrame, userScroll } = scrolledUpReader();

      h.handleSendMessage.mockImplementationOnce(() => {
        h.isLoading = true;
      });
      const onSend = ci.props!.onSend as OnSend;
      act(() => onSend(composed('and the next quarter?')));
      glide();
      expect(layout.top).toBe(600);
      nextFrame();

      // Their message lands, then the reply grows under it.
      rerender({});
      grow(1150);
      glide();
      expect(layout.top).toBe(750);
      nextFrame();
      grow(1400);
      glide();
      expect(layout.top).toBe(1000);
      nextFrame();

      // The follow keeps its rules: a scroll up leaves it again.
      scrollTo.mockClear();
      userScroll(800);
      grow(1500);
      glide();
      expect(scrollTo).not.toHaveBeenCalled();
    });

    it.each([
      ['an edit', 'onEditMessage', ['m1', 'edited']],
      ['a regenerate', 'onRegenerate', ['m1']],
      ['a retry', 'onRetry', []],
    ])('takes a reader who scrolled up to the end on %s', (_name, action, args) => {
      const { layout } = scrolledUpReader();
      act(() => (ml.actions![action] as (...a: unknown[]) => void)(...args));
      glide();
      expect(layout.top).toBe(600);
    });

    describe('when a reply finishes', () => {
      const REPLY_START = { other_preference: { reply_scroll: 'follow_start' } };

      /** A reader at the end of a thread while a turn streams a reply under
       *  them. The viewport is 400px; the reply's first line sits `replyAt` px
       *  down the transcript. */
      function streamTurn() {
        h.messages = [{ id: 'u1', role: 'user' }, { id: 'a1', role: 'assistant' }];
        const { rerender, container, grow, nextFrame, userScroll, ...kit } = renderTranscript();
        const layout = Object.assign(kit.layout, { replyAt: 0 });
        const setLoading = (loading: boolean) => {
          h.isLoading = loading;
          rerender({});
        };

        grow(1000);
        nextFrame();
        h.messages = [...h.messages, { id: 'u2', role: 'user' }, { id: 'a2', role: 'assistant' }];
        setLoading(true);
        // jsdom has no layout: the scroller's own top is 0.
        container.querySelector<HTMLElement>('[data-message-id="a2"] [data-reply-start]')!.getBoundingClientRect =
          () => ({ top: layout.replyAt - layout.top }) as DOMRect;
        grow(1600);
        glide();
        expect(layout.top).toBe(1200);
        nextFrame();
        scrollTo.mockClear();
        return { container, layout, grow, nextFrame, userScroll, setLoading };
      }

      it('brings the start of the reply under the viewport top and stops following', () => {
        h.preferences = REPLY_START;
        const { container, layout, grow, nextFrame, setLoading } = streamTurn();
        layout.replyAt = 900;
        setLoading(false);
        glideOneFrame();
        expect(layout.top).toBeLessThan(1200);
        expect(layout.top).toBeGreaterThan(884);
        glide();
        expect(layout.top).toBe(884);
        nextFrame();

        // The settled turn folds its work away above the reply: the line is held
        // under the viewport top as it moves.
        layout.replyAt = 700;
        grow(1400);
        expect(scrollTo).toHaveBeenLastCalledWith({ top: 684 });
        nextFrame();

        // Once the reader takes over, a turn they did not start here (an
        // answered approval resuming, a reconnect) grows under them without
        // carrying them off the reply.
        fireEvent.wheel(container);
        scrollTo.mockClear();
        setLoading(true);
        grow(1500);
        expect(scrollTo).not.toHaveBeenCalled();
      });

      it('follows the next turn when the reader sends while the reply is held', () => {
        h.preferences = REPLY_START;
        const { layout, grow, nextFrame, setLoading } = streamTurn();
        layout.replyAt = 900;
        setLoading(false);
        glide();
        nextFrame();
        h.handleSendMessage.mockImplementationOnce(() => {
          h.isLoading = true;
        });
        const onSend = ci.props!.onSend as OnSend;
        act(() => onSend(composed('and the next quarter?')));
        glide();
        expect(layout.top).toBe(1200);
        nextFrame();
        setLoading(true);
        grow(1700);
        glide();
        expect(layout.top).toBe(1300);
      });

      it('lands at once for a reader who prefers reduced motion', () => {
        vi.stubGlobal('matchMedia', (q: string) => ({ matches: q.includes('reduce'), media: q, addEventListener() {}, removeEventListener() {} }));
        h.preferences = REPLY_START;
        const { layout, setLoading } = streamTurn();
        layout.replyAt = 900;
        setLoading(false);
        expect(scrollTo).toHaveBeenLastCalledWith({ top: 884 });
        expect(frameQueue.size).toBe(0);
      });

      it('moves nothing when the reply fits on screen', () => {
        h.preferences = REPLY_START;
        const { layout, setLoading } = streamTurn();
        layout.replyAt = 1300;
        setLoading(false);
        glide();
        expect(scrollTo).not.toHaveBeenCalled();
        expect(layout.top).toBe(1200);
      });

      it('stays at the end under the default preference', () => {
        const { layout, setLoading } = streamTurn();
        layout.replyAt = 900;
        setLoading(false);
        glide();
        expect(scrollTo).not.toHaveBeenCalled();
        expect(layout.top).toBe(1200);
      });

      it('leaves a reader who scrolled up where they were', () => {
        h.preferences = REPLY_START;
        const { layout, userScroll, setLoading } = streamTurn();
        layout.replyAt = 900;
        userScroll(800);
        setLoading(false);
        glide();
        expect(scrollTo).not.toHaveBeenCalled();
        expect(layout.top).toBe(800);
      });
    });
  });

  it('reads the workspace folder from the workspace detail, which a turn re-reads after a settle', async () => {
    api.getWorkspace.mockResolvedValueOnce({
      workspace_id: 'ws-1',
      name: 'New Name',
      dir_name: 'New Name',
      previous_dir_names: ['Old Name'],
    });
    renderPanel({
      workspaces: [{ workspace_id: 'ws-1', name: 'Old Name', is_home: false, dir_name: 'Old Name', previous_dir_names: [] }],
    });
    await vi.waitFor(() => expect(ml.folders?.dirName).toBe('New Name'));
    expect(api.getWorkspace).toHaveBeenCalledWith('ws-1');
    expect(ml.folders?.previousDirNames).toEqual(['Old Name']);
  });

  it("fills in the older turns a thread opens without, under the reader's place", async () => {
    h.olderStatus = 'idle';
    try {
      renderPanel();
      await waitFor(() => expect(h.backfill).toHaveBeenCalledWith(expect.any(Function)));
    } finally {
      h.olderStatus = 'end';
    }
  });

  it('provides every HITL handler through MessageActionsContext so interrupt cards work', () => {
    renderPanel();
    const a = ml.actions!;
    // The context members are useStableHandler'd (identity must survive every
    // streamed chunk), so assert delegation, not identity.
    const wiring: Array<[string, ReturnType<typeof vi.fn>]> = [
      ['onAnswerQuestion', h.handleAnswerQuestion],
      ['onSkipQuestion', h.handleSkipQuestion],
      ['onApproveCreateWorkspace', h.handleApproveCreateWorkspace],
      ['onRejectCreateWorkspace', h.handleRejectCreateWorkspace],
      ['onApproveStartQuestion', h.handleApproveStartQuestion],
      ['onRejectStartQuestion', h.handleRejectStartQuestion],
      ['onApproveAnalyst', h.handleApproveAnalyst],
      ['onRejectAnalyst', h.handleRejectAnalyst],
      ['onApproveSecretaryAction', h.handleApproveSecretaryAction],
      ['onRejectSecretaryAction', h.handleRejectSecretaryAction],
      ['onResumeCreditPause', h.handleResumeCreditPause],
    ];
    for (const [key, spy] of wiring) {
      expect(typeof a[key]).toBe('function');
      (a[key] as (arg: unknown) => void)('i1');
      expect(spy).toHaveBeenCalledWith('i1');
    }
  });

  it('provides message-action handlers and passes stored feedback as data', () => {
    renderPanel();
    const a = ml.actions!;
    // Thumbs address a backend turn, not a bubble id.
    (a.onThumbUp as (turnIndex: number) => void)(2);
    expect(h.handleThumbUp).toHaveBeenCalledWith(2);
    (a.onThumbDown as (t: number, c: string[], m: string | null, k: boolean) => void)(2, ['wrong'], 'note', true);
    expect(h.handleThumbDown).toHaveBeenCalledWith(2, ['wrong'], 'note', true);
    // Stored ratings ride as a turn-keyed map on MessageList, not a lookup callback.
    expect(ml.props!.feedbackByTurn).toBe(h.feedbackByTurn);
    // Edit/regenerate/retry are thin wrappers (they thread the model picker), so
    // assert they're wired and delegate to the hook.
    expect(typeof a.onEditMessage).toBe('function');
    (a.onEditMessage as (id: string, c: string) => void)('m1', 'edited');
    expect(h.handleEditMessage).toHaveBeenCalledWith('m1', 'edited', undefined);
    (a.onRegenerate as (id: string) => void)('m1');
    expect(h.handleRegenerate).toHaveBeenCalledWith('m1', undefined);
    (a.onRetry as () => void)();
    expect(h.handleRetry).toHaveBeenCalled();
    // In a workspace → no hand-off context.
    expect(ml.props!.dispatcherContext).toBeNull();
  });

  it('says the next send summarizes first, and every turn it starts carries the skip', async () => {
    h.nextSummary = { reason: 'cold', at: 1, now: 1 };
    renderPanel();
    // Said on the composer's context ring, which the composer draws.
    const summary = () => (ci.props!.notices as ComposerNotices).summary;
    await waitFor(() => expect(summary()?.reason).toBe('cold'));
    act(() => summary()!.toggleSkip());
    expect(summary()?.skipped).toBe(true);

    const a = ml.actions!;
    act(() => (ci.props!.onSend as OnSend)(composed('hi')));
    (a.widgetPrompts as WidgetPrompts).sendPrompt!('from a widget');
    (a.onEditMessage as (id: string, c: string) => void)('m1', 'edited');
    (a.onRegenerate as (id: string) => void)('m1');
    (a.onRetry as () => void)();
    expect(h.handleSendMessage.mock.calls.map((call) => (call[3] as Record<string, unknown>).keepFullContext)).toEqual([true, true]);
    expect(h.handleEditMessage).toHaveBeenCalledWith('m1', 'edited', undefined, true);
    expect(h.handleRegenerate).toHaveBeenCalledWith('m1', undefined, true);
    expect(h.handleRetry).toHaveBeenCalledWith(undefined, true);
  });

  it("answers a widget's startThread with a new chat in the panel, its first message the text with the chart's skill", () => {
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
    try {
      renderPanel();
      const sent = { data: { scenario: 'bear' }, widgetId: 'widget-call_w', title: 'Scenarios' };
      const before = ml.actions!;
      act(() => (before.widgetPrompts as WidgetPrompts).startThread!('Explore the bear case', sent));
      // A new chat: the transcript's actions are a new body's.
      expect(ml.actions).not.toBe(before);
      act(() => vi.advanceTimersByTime(100));
      expect(h.handleSendMessage).toHaveBeenCalledTimes(1);
      const [text, contexts] = h.handleSendMessage.mock.calls[0] as [string, Array<Record<string, unknown>>];
      expect(text).toBe('Explore the bear case');
      expect(contexts).toEqual([
        expect.objectContaining({ type: 'skills', name: 'chart-annotation' }),
        expect.objectContaining({ type: 'widget', widget_id: 'widget-call_w' }),
      ]);
      // Sent once, not again by a later render.
      act(() => vi.advanceTimersByTime(1000));
      expect(h.handleSendMessage).toHaveBeenCalledTimes(1);
    } finally {
      vi.useRealTimers();
    }
  });

  it("sends a widget's new-thread message nowhere once the chat moves on before it goes", () => {
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
    try {
      setMarketThreadId('ws-1', 'MSFT', 'thread-msft');
      const { rerender } = renderPanel();
      act(() => (ml.actions!.widgetPrompts as WidgetPrompts).startThread!('Explore', undefined));
      // A symbol switch inside the first send's wait reopens that symbol's thread.
      rerender({ symbol: 'MSFT' });
      act(() => vi.advanceTimersByTime(1000));
      expect(h.handleSendMessage).not.toHaveBeenCalled();
    } finally {
      vi.useRealTimers();
    }
  });

  it('takes what an offload leaves as the next summary, and clears it after a summary', async () => {
    const after = { reason: 'threshold' };
    api.offloadThread.mockResolvedValueOnce({ offloaded_args: 1, offloaded_reads: 0, next_summary: after });
    renderPanel();
    const onAction = ci.props!.onAction as (cmd: { name: string }) => void;
    await act(async () => onAction({ name: 'offload' }));
    expect(h.setNextSummaryFor).toHaveBeenLastCalledWith('thread-xyz', after);
    await act(async () => onAction({ name: 'compact' }));
    expect(h.setNextSummaryFor).toHaveBeenLastCalledWith('thread-xyz', null);
  });

  it('wires the stop button to the hook hard-cancel (stopWorkflow)', async () => {
    renderPanel();
    expect(typeof ci.props!.onStop).toBe('function');
    // onStop flips `wasStopped` synchronously then fires stopWorkflow — wrap in act.
    await act(async () => { (ci.props!.onStop as () => void)(); });
    expect(h.stopWorkflow).toHaveBeenCalledTimes(1);
  });

  it('disables the input while an interrupt is pending', () => {
    renderPanel();
    expect(ci.props!.disabled).toBe(false);

    h.pendingInterrupt = { interruptId: 'i1' };
    ci.props = null;
    renderPanel();
    expect(ci.props!.disabled).toBe(true);
  });

  it('routes /compact and /offload action commands to the thread', () => {
    renderPanel();
    const onAction = ci.props!.onAction as (cmd: { name: string }) => void;
    onAction({ name: 'compact' });
    expect(api.summarizeThread).toHaveBeenCalledWith('thread-xyz');
    onAction({ name: 'offload' });
    expect(api.offloadThread).toHaveBeenCalledWith('thread-xyz');
  });

  it('forwards typed slash commands as skill + subagent contexts on send', () => {
    renderPanel();
    const onSend = ci.props!.onSend as OnSend;
    onSend(composed('draw a trend line', [
      { type: 'skill', name: 'deep-research', skillName: 'deep-research' },
      { type: 'subagent', name: 'subagent' },
    ]));

    expect(h.handleSendMessage).toHaveBeenCalledTimes(1);
    const contexts = h.handleSendMessage.mock.calls[0][1] as Array<Record<string, unknown>>;
    // A typed skill rides alongside the single chart's guide.
    expect(contexts).toEqual(expect.arrayContaining([
      expect.objectContaining({ type: 'skills', name: 'chart-annotation' }),
      expect.objectContaining({ type: 'skills', name: 'deep-research' }),
      expect.objectContaining({ type: 'directive' }),
    ]));
  });

  it('sends the cards in the box to the agent, not only to the bubble', () => {
    renderPanel();
    const card = { widget_type: 'chat.mcp_app', widget_id: 'mcp-app:v1', label: 'Draw', captured_at: '', text: 'note', data: {} };
    act(() => (ci.props!.onSend as (s: unknown) => void)({
      message: 'Compare them', text: 'Compare them', files: [], mentions: [], commands: [], modelOptions: { widgetSnapshots: [card] },
    }));
    const [, contexts] = h.handleSendMessage.mock.calls.at(-1)!;
    expect(contexts.filter((c: { type: string }) => c.type === 'widget')).toEqual([expect.objectContaining({ widget_id: 'mcp-app:v1', text: 'note' })]);
  });

  it('does not claim the single chart is visible while a layout is unavailable', () => {
    renderPanel({ readLayout: () => null });
    (ci.props!.onSend as OnSend)(composed('Why did this happen?', []));
    const [skill] = h.handleSendMessage.mock.calls[0][1];
    expect(skill.name).toBe('chart-layout');
    expect(skill.instruction).toBeUndefined();
  });

  it('reads the current visible layout at send time', () => {
    let through = '2026-01-10';
    renderPanel({ readLayout: () => JSON.stringify({ through, benchmark: 'SMH' }) });
    through = '2026-02-20';
    (ci.props!.onSend as OnSend)(composed('Why did this happen?', []));
    const [skill] = h.handleSendMessage.mock.calls[0][1];
    expect(skill.name).toBe('chart-layout');
    expect(skill.instruction).toContain('2026-02-20');
    expect(skill.instruction).toContain('SMH');
    expect(skill.instruction).toContain('Live inspection unavailable');
  });

  it('keeps an explicitly requested annotation beside a layout without repeating the layout skill', () => {
    renderPanel({ readLayout: () => '{"id":"pattern-explorer"}' });
    (ci.props!.onSend as OnSend)(composed('Review the layout and mark support on the single chart', [
      { type: 'skill', name: 'chart-layout', skillName: 'chart-layout' },
      { type: 'skill', name: 'chart-annotation', skillName: 'chart-annotation' },
    ]));
    expect(h.handleSendMessage.mock.calls[0][1]).toEqual([
      { type: 'skills', name: 'chart-layout', instruction: expect.stringContaining('pattern-explorer') },
      { type: 'skills', name: 'chart-annotation' },
    ]);
  });

  it('does not double-inject chart-annotation when typed explicitly', () => {
    renderPanel();
    const onSend = ci.props!.onSend as OnSend;
    onSend(composed('annotate', [
      { type: 'skill', name: 'chart-annotation', skillName: 'chart-annotation' },
    ]));

    const contexts = h.handleSendMessage.mock.calls[0][1] as Array<Record<string, unknown>>;
    const chartCtx = contexts.filter((c) => c.name === 'chart-annotation');
    expect(chartCtx).toHaveLength(1);
  });

  it('shows "Open in Chat" for an active thread and deep-links to /chat/t/{id}', () => {
    renderPanel();
    const btn = screen.getByText('Open in Chat');
    fireEvent.click(btn);
    expect(screen.getByTestId('chat-page')).toBeInTheDocument();
  });

  it('falls back to "Return to Chat" before a thread exists, when arrived from chat', () => {
    h.threadId = '__default__';
    const onReturnToChat = vi.fn();
    renderPanel({ onReturnToChat });

    expect(screen.queryByText('Open in Chat')).not.toBeInTheDocument();
    fireEvent.click(screen.getByText('Return to Chat'));
    expect(onReturnToChat).toHaveBeenCalledTimes(1);
  });

  it('drops a forwarded ?thread when the symbol switches to a fresh chat', () => {
    // The panel opens on the URL's thread, and a reload would open it again:
    // once the symbol moves to one with no saved thread, the URL has to agree
    // with the fresh chat on screen or the reload binds the old conversation
    // to the new symbol.
    h.threadId = '__default__';
    const view = renderPanel({}, '/market?thread=thread-xyz');
    expect(screen.getByTestId('search').textContent).toBe('?thread=thread-xyz');
    view.rerender({ symbol: 'MSFT' });
    expect(screen.getByTestId('search').textContent).toBe('');
    expect(userLocalStorage.getItem('marketview_thread_id_ws-1_MSFT')).toBeNull();
  });

  it('shows no continue button on a fresh chat with no return path', () => {
    h.threadId = '__default__';
    renderPanel();
    expect(screen.queryByText('Open in Chat')).not.toBeInTheDocument();
    expect(screen.queryByText('Return to Chat')).not.toBeInTheDocument();
  });

  describe('the Subagents toggle', () => {
    
    it("hands the composer a new thread's setting, and a flip rides the next send", () => {
      h.threadId = '__default__';
      renderPanel();
      expect(ci.props!.subagentsAllowed).toBe(true);

      act(() => { void (ci.props!.onToggleSubagents as (next: boolean) => Promise<boolean>)(false); });
      expect(ci.props!.subagentsAllowed).toBe(false);
      act(() => (ci.props!.onSend as OnSend)(composed('Build me a DCF')));
      expect(h.handleSendMessage.mock.calls[0][3]).toMatchObject({ subagentsAllowed: false });
    });

    it("shows a new thread the user's default, which its send leaves to the server", () => {
      h.threadId = '__default__';
      h.preferences = { other_preference: { subagents_default: false } };
      renderPanel();
      expect(ci.props!.subagentsAllowed).toBe(false);
      act(() => (ci.props!.onSend as OnSend)(composed('Build me a DCF')));
      expect((h.handleSendMessage.mock.calls[0][3] as Record<string, unknown>).subagentsAllowed).toBeUndefined();
    });

    it('rides a Chief of Staff send too', async () => {
      h.threadId = '__default__';
      renderPanel(ALL);
      await vi.waitFor(() => expect(ci.props).not.toBeNull());
      act(() => { void (ci.props!.onToggleSubagents as (next: boolean) => Promise<boolean>)(false); });
      act(() => (ci.props!.onSend as OnSend)(composed('What is AAPL doing?')));
      expect(h.handleSendMessage.mock.calls[0][3]).toMatchObject({ subagentsAllowed: false });
    });
  });

  it('opens the gone dialog for a tool row whose record the transcript no longer holds', () => {
    // The click used to be swallowed when the lookup missed, which reads as a
    // dead row; the dialog itself already says the call is gone.
    renderPanel();
    const open = ml.actions!.onToolCallDetailClick as (toolCallId: string) => void;
    act(() => open('tc-missing'));
    expect(screen.getByText(/no longer in the chat/i)).toBeInTheDocument();
  });

  // A Chief of Staff turn may start on another Default than the account's,
  // and a thread whose row names no model sends none, as in the chat view.
  it.each([
    ['all', true],
    ['workspace', false],
  ] as const)("holds the composer's model as its role's and sends what the thread sends (scope %s)", (scope, chiefOfStaff) => {
    vi.mocked(useThreadModel).mockClear();
    renderPanel({ ...(scope === 'all' ? ALL : {}), scope });
    expect(vi.mocked(useThreadModel)).toHaveBeenLastCalledWith(expect.objectContaining({ chiefOfStaff }));
    const held = vi.mocked(useThreadModel).mock.results.at(-1)!.value as ReturnType<typeof useThreadModel>;
    expect(ci.props).toHaveProperty('sendModel', held.sendModel);
  });

  describe('the Chief of Staff', () => {
    it("runs on Home's row", async () => {
      renderPanel(ALL);
      await screen.findByTestId('chat-input');
      expect(vi.mocked(useChatMessages).mock.lastCall![0]).toBe('home-ws');
    });

    it("reads Home's folder from the workspace detail, which a turn re-reads once Home is bound", async () => {
      // Home's cached row can predate its folder, so the folder comes from the detail.
      api.getWorkspace.mockResolvedValueOnce({ workspace_id: 'home-ws', is_home: true, dir_name: 'Home', previous_dir_names: [] });
      renderPanel(ALL);
      await vi.waitFor(() => expect(ml.folders?.dirName).toBe('Home'));
      expect(api.getWorkspace).toHaveBeenCalledWith('home-ws');
    });

    it('carries the thread into the work it hands off', async () => {
      renderPanel(ALL);
      await screen.findByTestId('chat-input');
      expect(ml.props!.dispatcherContext).toEqual({ threadId: 'thread-xyz', workspaceId: 'home-ws' });
    });

    it('explains an empty workspace list without naming PTC', async () => {
      renderPanel({ ...ALL, workspaces: [], selectedWorkspaceId: null });
      await screen.findByTestId('chat-input');
      expect(ci.props?.emptyWorkspacesHint).toBe('Create a workspace in /chat to work in one');
    });

    it('hands the composer its scope and passes a pick up', async () => {
      const onScopeChange = vi.fn();
      renderPanel({ ...ALL, onScopeChange });
      await screen.findByTestId('chat-input');
      expect(ci.props?.scope).toBe('all');
      act(() => (ci.props?.onScopeChange as (scope: string) => void)('workspace'));
      expect(onScopeChange).toHaveBeenCalledWith('workspace');
    });
  });
});
