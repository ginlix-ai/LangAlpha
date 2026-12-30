/**
 * Report-back watch, extracted from useChatMessages. After a hand-off the
 * backend fires a follow-up "report-back" workflow on the dispatching (Chief
 * of Staff) thread per completed analyst run; a tail subagent on any
 * thread posts a notification turn the same way. This hook drives the thread
 * to each report-back turn PUSH-FIRST: a persistent SSE watch delivers a
 * state snapshot on every (re)subscribe plus pub/sub wakes after it, and
 * catch-up pulls run only on discrete events
 * (load / re-activation / re-subscribe / stream-end / task-stream-end). There
 * is no polling loop — a (re)subscribe is gapless by construction because the
 * snapshot carries everything published while the client was away.
 *
 * The watch is KEYED to the dispatching thread and survives navigation into the
 * dispatched analyst thread, attaching only while its dispatching thread is on
 * screen and idle: that is how a report-back and a live analyst stream coexist. The
 * host (useChatMessages) injects the shared stream primitives and calls `arm`
 * at load AND on hand-off approve (subscribe-at-dispatch: a wake fired mid-turn is
 * latched, pub/sub has no replay), `markRunsRendered` after each history load,
 * `onStreamEnd` at dispatch-turn end, and `reconnectIfStaleRun` when a cached
 * view is shown again or the feed announces a run it did not start.
 */
import { useCallback, useEffect, useMemo, useRef, useState, type MutableRefObject } from 'react';
import { useQueryClient } from '@tanstack/react-query';
import { queryKeys } from '@/lib/queryKeys';
import {
  getReportBackStatus,
  getWorkflowStatus,
  watchThread,
  type NextSummary,
  type OwedReportKind,
  type OwedReportsRead,
  type ReportBackOwedThread,
  type ReportBackStatusResponse,
  type WorkflowStatusResponse,
} from '../utils/api';
import { computerWaitReader } from '@/lib/threadLifecycle/computerWait';
// From the dependency-free signal module (not `../utils/api`) so decoding still
// works where the hook tests mock `../utils/api`.
import { decodeReportBackSignal, reportOwedForStatus, shouldArmForStatus, shouldArmReportBack } from '../utils/reportBackSignal';
import { isLastingRefusal } from '@/api/errors';

/**
 * Re-subscribe pacing for the push watch. The watch NEVER stops retrying while
 * armed — a wake has no replay, so an orphaned watch loses it silently; only
 * the request RATE is bounded. A connection that lived the stable window
 * re-attaches instantly (that is the backend's ~30-min recycle); anything
 * shorter — network flap, hard-failing endpoint, proxy that closes right after
 * the snapshot — doubles the delay up to the cap (~2 req/min worst case).
 */
const REPORT_BACK_RESUBSCRIBE_MIN_DELAY_MS = 1_000;
const REPORT_BACK_RESUBSCRIBE_MAX_DELAY_MS = 30_000;
const REPORT_BACK_STABLE_CONNECTION_MS = 30_000;

/** The catch-up status read; a hung one would hold every later check. */
const STATUS_READ_TIMEOUT_MS = 10_000;

/**
 * One idle status read never disarms the watch by itself: every read source
 * can race a ms-scale server registration gap (approve-path pendingness, a
 * task settle → outbox enqueue, a notification turn's stream-end against a
 * sibling task's settle). An idle observation instead schedules ONE confirming
 * re-read this far out; only a confirm that STILL finds idle-with-no-producers
 * tears down. Bounded: one extra read per idle observation, no periodic loop.
 * Sized past dispatch-admission latency (the longest of those gaps); the cost
 * of oversizing is only a subscription held open a little longer, since the
 * chat-input tip follows each read and never waits on the confirm.
 */
const REPORT_BACK_IDLE_CONFIRM_MS = 15_000;

/**
 * Max attach attempts per run id within one watch generation. A zero-content
 * stream end releases the run for ONE retry (a failed first attach must not
 * poison the dedup), but a run whose stream never yields must not re-attach
 * forever.
 */
const REPORT_BACK_MAX_ATTACH_ATTEMPTS = 2;

/**
 * Idle cap for a report-back catch-up reconnect. The per-run stream closes on
 * its run_end, but a wedged run never writes one, and a reader that never
 * resolves strands the spinner + isStreamingRef — unrecoverably, since every
 * reconcile bails on isStreamingRef. Chosen well above the dispatching thread's
 * inter-token + first-event gaps so a healthy summary is never truncated.
 */
const REPORT_BACK_IDLE_ABORT_MS = 4_000;

/**
 * Max idle-watchdog re-arms before force-releasing a report-back reconnect. The
 * watchdog probes `/status` on each idle window and re-arms while the run is
 * still ours (a quiet window is not proof of terminality); this bounds a
 * genuinely wedged run to ~24s. Consumed by the gate in useChatMessages'
 * reconnectToStream (co-located with REPORT_BACK_IDLE_ABORT_MS).
 */
export const REPORT_BACK_IDLE_MAX_REARMS = 6;

/** Options accepted by the host's shared reconnect reader. */
interface ReconnectToStreamOptions {
  activeTasks?: string[];
  runId?: string | null;
  resetCursor?: boolean;
  idleAbortMs?: number;
  /**
   * Whether to wipe the subagent detail-card projection before reattaching.
   * History-backed reconnects set true (they replay the run and would double
   * cards); a report-back attach sets false (no subagent replay — a wipe would
   * only strand a live sibling). See reconnectToStream in useChatMessages.
   */
  resetSubagentProjection?: boolean;
}

/** Reloads asked for a newest run the transcript lacks: one can fail. */
const MISSING_RUN_RELOADS = 3;

export interface UseReportBackWatchParams {
  /** The visible thread id (prop). */
  threadId: string;
  /** The workspace id (prop). */
  workspaceId: string;
  /** Ref-based visible thread id (latched from Content-Location for a new chat). */
  threadIdRef: MutableRefObject<string>;
  /** True while a main/reconnect stream is live. */
  isStreamingRef: MutableRefObject<boolean>;
  /** The active run id on screen (the attach dedup key). */
  currentRunIdRef: MutableRefObject<string | null>;
  /** Counts the runs a live frame named here (session/latestRun.ts). */
  latestRunEpochRef: MutableRefObject<number>;
  /** Whether the transcript shows a reply of this run, more than a placeholder. */
  showsRun: (runId: string) => boolean;
  /**
   * Highest turn_index the host view has rendered (null = no history load
   * yet). Compared against `/status.latest_turn_index` on reactivation to
   * catch turns whose run finished while the view was hidden (terminal runs
   * carry no reconnectable run_id to compare).
   */
  lastRenderedTurnIndexRef: MutableRefObject<number | null>;
  /** Set once this instance's initial history load settled. */
  historyLoadedKeyRef: MutableRefObject<string | null>;
  /** Set while a thread load is in flight, from its /status read to its reconnect. */
  threadLoadingRef: MutableRefObject<object | null>;
  /** Mirrors the host's isLoading, set by a send, edit or regenerate before it takes the stream. */
  isLoadingRef: MutableRefObject<boolean>;
  /** The host's shared reconnect reader. */
  reconnectToStream: (opts?: ReconnectToStreamOptions) => Promise<void>;
  /**
   * Bump the host's reload trigger, re-running the full load-then-reconnect
   * flow (/status → history replay → reconnect to the live run).
   */
  requestHistoryReload: () => void;
  /**
   * True while report-back producers are still undecided — open per-task
   * subagent streams on a thread. While true, an `idle` status read must
   * NOT tear the watch down: a tail report-back only becomes `pending` once
   * its subagent completes, so mid-run idleness proves nothing.
   */
  hasOpenProducers?: () => boolean;
  /** Takes what the thread's next send summarizes first from a /status read. */
  setNextSummary: (next: NextSummary | null) => void;
}

export interface ReportBackWatch {
  /** React-state mirror of the watch-armed flag: a report-back run here is the watch's to attach. */
  awaitingReportBack: boolean;
  /**
   * The chat-input tip: the armed watch's latest read says a report-back is
   * still owed. Apart from the armed flag because the watch outlives it on
   * purpose, confirming an idle read before it stops listening.
   */
  reportBackOwed: boolean;
  /**
   * The dispatched threads the tip waits on, oldest first, while the tip is
   * up and the latest read named any; null otherwise. A read can name none
   * while a report is owed: a thread's slice names the analysts its
   * hand-offs went to but not its own subagents, and a thread in a deleted
   * workspace or another owner's has no label.
   */
  owedThreads: ReportBackOwedThread[] | null;
  /**
   * Whose reports the tip waits on, while the tip is up and a read named
   * them; null otherwise, or from a backend that does not say.
   */
  owedKinds: OwedReportKind[] | null;
  /**
   * High-level arm: mark awaiting, open/keep the keyed watch, seed the
   * backend-named run, and optionally poke a catch-up reconcile. Seeds AFTER
   * arming, since a fresh arm tears down + rebuilds and would drop the seed.
   * `read` is what a full /status in hand named as owed: the watch's own reads
   * wait out a live turn, which would leave the tip unnamed until it ends.
   * `owed` sets the tip (up by default); null leaves it as it stands, for an
   * arm that owes nothing new, such as a command moving to the background.
   */
  arm: (
    dispatcherThreadId: string | null | undefined,
    reportBackRunId: string | null | undefined,
    pokeSource: string | null,
    read?: OwedReportsRead,
    owed?: boolean | null,
  ) => void;
  /**
   * Record run ids whose turns are already on screen (a fresh history replay
   * rendered every persisted turn — and a drained run is always persisted before
   * it enters the recents list), so the recent-runs catch-up never re-attaches
   * them as duplicates. Call after each successful history load with that load's
   * `/status.recent_report_back_run_ids`.
   */
  markRunsRendered: (runIds: string[] | null | undefined) => void;
  /**
   * Re-arm at the dispatch turn's stream end (no-op if a watch is already live)
   * and poke a catch-up reconcile — the next ordered report-back may be queued.
   * Keyed to the watch's dispatching thread so a stream-end while the user is on the
   * dispatched analyst thread never re-points the watch at the analyst thread.
   */
  onStreamEnd: () => void;
  /**
   * Bring a cached view in line with a run/report-back it did not start, when
   * it is shown again or the feed announces one. Resolves false when the
   * caller should ask again: the view was streaming or loading, no history
   * load has settled on it yet, the /status read failed for a reason that can
   * pass (network, timeout, 5xx, an expired session, a rate limit), it asked
   * for a reload that a later check has yet to find settled, the turn count of
   * a thread that has run came back unread, or a report-back left to the watch
   * may hide another missed turn. `watched` names runs announced while the
   * watch was armed: when each is a report-back run the check is the watch's
   * and does nothing more, and otherwise it runs in full.
   */
  reconnectIfStaleRun: (watched?: readonly string[] | null) => Promise<boolean>;
}

/**
 * Owns the report-back watch's dedicated refs, constants and lifecycle. All
 * closures are recreated each render (capturing the latest injected deps),
 * matching the original inline behavior in useChatMessages — but the RETURNED
 * methods are identity-stable facades over a latest-impl ref, so hosts can
 * list them in useCallback/useEffect deps without churning per render.
 */
export function useReportBackWatch(params: UseReportBackWatchParams): ReportBackWatch {
  const {
    threadId,
    workspaceId,
    threadIdRef,
    isStreamingRef,
    currentRunIdRef,
    latestRunEpochRef,
    showsRun,
    lastRenderedTurnIndexRef,
    historyLoadedKeyRef,
    threadLoadingRef,
    isLoadingRef,
    reconnectToStream,
    requestHistoryReload,
    hasOpenProducers,
    setNextSummary,
  } = params;

  const queryClient = useQueryClient();
  const awaitingReportBackRef = useRef(false);
  // React-state mirror of awaitingReportBackRef; the ref stays the synchronous
  // source of truth.
  const [awaitingReportBack, setAwaitingReportBackState] = useState(false);
  const [reportBackOwed, setReportBackOwed] = useState(false);
  const [owedThreads, setOwedThreads] = useState<ReportBackOwedThread[] | null>(null);
  const [owedKinds, setOwedKinds] = useState<OwedReportKind[] | null>(null);
  const setAwaiting = useCallback((v: boolean) => {
    awaitingReportBackRef.current = v;
    setAwaitingReportBackState(v);
    if (!v) {
      setReportBackOwed(false);
      setOwedThreads(null);
      setOwedKinds(null);
    }
  }, []);
  // Every read sends new arrays; keep the old ones while nothing in them
  // changed so the composer does not re-render on each wake. A read that could
  // not name them (null) keeps the last ones too: unknown is not none, and only
  // an empty list clears them.
  const rememberOwed = useCallback((read: OwedReportsRead | undefined) => {
    const threads = read?.owed_threads;
    if (threads != null) setOwedThreads((prev) => (sameOwedThreads(prev, threads) ? prev : threads));
    const kinds = read?.owed_report_kinds;
    if (kinds != null) setOwedKinds((prev) => (sameKinds(prev, kinds) ? prev : kinds));
  }, []);
  const reportBackWatchAbortRef = useRef<AbortController | null>(null);
  // The active watch's reconcile fn, exposed so gap events outside the watch
  // closure (thread-load, re-activation, stream-end) can poke an immediate
  // catch-up. Stale pokes are ignored by the closure's own epoch check.
  const reportBackReconcileRef = useRef<
    ((source: string, wakeRunId?: string | null) => Promise<void>) | null
  >(null);
  // The dispatching thread the active watch is keyed to (NOT the visible thread):
  // this is what lets the watch survive navigation into the dispatched analyst
  // thread and render only when its dispatching thread is back on screen.
  const reportBackWatchThreadIdRef = useRef<string | null>(null);
  // Ordered FIFO of backend-named run ids not yet attached. A dispatching thread can
  // dispatch N concurrent hand-offs, and two wakes landing while the dispatch turn
  // still streams must BOTH survive to attach at stream end (a single-slot latch
  // let wake #2 overwrite wake #1). Deduped on enqueue, drained head-first (one
  // attach per reconcile; the stream-end poke fires the next), dropped whole on
  // teardown.
  const reportBackRunQueueRef = useRef<string[]>([]);
  // Run ids already on screen this session (attached report-backs, foreground
  // runs, history-replayed turns). Filters the recents catch-up so a drained but
  // already-rendered run never re-attaches as a duplicate. Deliberately
  // SESSION-scoped — survives watch teardown/re-arm, like the rendered bubbles.
  const attachedRunIdsRef = useRef<Set<string>>(new Set());

  // Latch a named run into the FIFO, collapsing redundant deliveries (a wake
  // plus /status naming the same run) to a single entry.
  const enqueueReportBackRun = (runId: string | null | undefined) => {
    if (!runId) return;
    if (attachedRunIdsRef.current.has(runId)) return;
    if (runId === currentRunIdRef.current) return;
    if (reportBackRunQueueRef.current.includes(runId)) return;
    reportBackRunQueueRef.current.push(runId);
  };

  // See {@link ReportBackWatch.markRunsRendered}. Also purges the queue so a
  // re-replay (reloadTrigger) can't leave a now-rendered run queued.
  const markRunsRendered = (runIds: string[] | null | undefined) => {
    if (!runIds || runIds.length === 0) return;
    for (const rid of runIds) attachedRunIdsRef.current.add(rid);
    reportBackRunQueueRef.current = reportBackRunQueueRef.current.filter(
      (rid) => !attachedRunIdsRef.current.has(rid),
    );
  };
  // Generation token, bumped on every teardown so in-flight wake/poll callbacks
  // bail. (Can't key off threadIdRef: its two writers — prop sync and the stream
  // metadata handler — disagree transiently on a fresh thread.)
  const reportBackWatchEpochRef = useRef(0);

  const stopReportBackWatch = () => {
    reportBackWatchEpochRef.current += 1;
    reportBackWatchThreadIdRef.current = null;
    // Drop the pending queue; attachedRunIdsRef survives on purpose (what's
    // rendered stays rendered).
    reportBackRunQueueRef.current = [];
    reportBackReconcileRef.current = null;
    if (reportBackWatchAbortRef.current) {
      reportBackWatchAbortRef.current.abort();
      reportBackWatchAbortRef.current = null;
    }
  };

  // Drive the dispatching thread to each report-back turn as the analysts complete.
  // The backend serializes N concurrent dispatches into ordered turns, so the
  // watch is PERSISTENT: it attaches the current head run, and the next
  // reconcile (after that turn's stream ends) discovers the next head, until
  // /status reports pending_report_back=false.
  //
  // The backend names each report-back run explicitly: a fire-and-forget Redis
  // pub/sub wake (`thread:wake:{tid}`) carries the run_id, and `/status`
  // (`report_back_run_id`) durably records it for clients that missed the wake.
  const startReportBackWatch = (dispatcherThreadId?: string | null) => {
    const tid = dispatcherThreadId ?? threadIdRef.current;
    if (!tid || tid === '__default__') return;

    // Idempotent: a watch for this dispatching thread is already running. Re-arming on
    // return must NOT tear it down — that would drop its captured run ids.
    if (reportBackWatchAbortRef.current && reportBackWatchThreadIdRef.current === tid) return;

    stopReportBackWatch();
    reportBackWatchThreadIdRef.current = tid;

    const epoch = reportBackWatchEpochRef.current;

    let consumed = false;
    let inFlight = false;
    // Latched when a reconcile arrives while another is in flight: the
    // in-flight /status read predates whatever the new signal announced, so
    // dropping it would strand the update until the next event. Only the
    // SOURCE is latched — the drain pass re-fetches, which is always at least
    // as fresh as any payload the latched signal carried.
    let queuedReconcile: string | null = null;
    // Re-subscribe pacing state — see REPORT_BACK_RESUBSCRIBE_*.
    let resubscribeDelayMs = REPORT_BACK_RESUBSCRIBE_MIN_DELAY_MS;
    let connectedAt = 0;
    // One-shot idle-confirm — see REPORT_BACK_IDLE_CONFIRM_MS.
    let idleConfirmTimer: ReturnType<typeof setTimeout> | null = null;
    // Per-run zero-content attach failures — see REPORT_BACK_MAX_ATTACH_ATTEMPTS.
    const attachFailures = new Map<string, number>();

    const clearIdleConfirm = () => {
      if (idleConfirmTimer !== null) {
        clearTimeout(idleConfirmTimer);
        idleConfirmTimer = null;
      }
    };
    const scheduleIdleConfirm = () => {
      if (idleConfirmTimer !== null) return;
      idleConfirmTimer = setTimeout(() => {
        idleConfirmTimer = null;
        if (reportBackWatchEpochRef.current !== epoch || consumed) return;
        void reconcile('idleConfirm');
      }, REPORT_BACK_IDLE_CONFIRM_MS);
    };

    // Attach to the named run's per-run stream (which replays buffered events
    // even after completion) so the summary streams into a fresh bubble — no
    // full-history reload, which would also duplicate the live dispatch card.
    // Skips the run already on screen.
    const attach = async (runId: string | null, activeTasks: string[]) => {
      if (!runId || runId === currentRunIdRef.current) return false;
      clearIdleConfirm(); // attaching IS evidence of life
      // This run is the report arriving. Whether another is still owed is the
      // next read's to say, so the tip stays down when the stream ends. So are
      // the names: the list held now still names the Analyst reporting.
      setReportBackOwed(false);
      setOwedThreads(null);
      setOwedKinds(null);
      // Record BEFORE streaming so a racing reconcile / recents read can't
      // re-enqueue this run; un-recorded below if the stream delivered nothing.
      attachedRunIdsRef.current.add(runId);
      // idleAbortMs bounds the catch-up: the per-run stream closes on run_end,
      // but a run that never started or wedged never writes one. See
      // REPORT_BACK_IDLE_ABORT_MS.
      // resetSubagentProjection:false — a report-back attach replays only the
      // synthetic notification turn, never subagent events, so the reader's
      // subagent-card wipe would only destroy a still-running sibling's live
      // detail projection with nothing to rebuild it. Preserve it.
      await reconnectToStream({ activeTasks, runId, resetCursor: true, idleAbortMs: REPORT_BACK_IDLE_ABORT_MS, resetSubagentProjection: false });
      // A zero-content stream end releases currentRunIdRef in the reader's
      // teardown — read that as "never actually rendered" and un-record the run
      // for a bounded retry.
      if (currentRunIdRef.current === null) {
        const failures = (attachFailures.get(runId) ?? 0) + 1;
        attachFailures.set(runId, failures);
        if (failures < REPORT_BACK_MAX_ATTACH_ATTEMPTS) attachedRunIdsRef.current.delete(runId);
      }
      return true;
    };

    // Drain ONE attach off the FIFO head; heads that dedup are dropped and the
    // next tried. Returns false only with an emptied queue, so the idle-teardown
    // check below can trust "no attach" to mean "nothing un-attached remains".
    const attachQueueHead = async (activeTasks: string[]): Promise<boolean> => {
      while (reportBackRunQueueRef.current.length > 0) {
        const head = reportBackRunQueueRef.current.shift()!;
        if (attachedRunIdsRef.current.has(head) || head === currentRunIdRef.current) continue;
        if (await attach(head, activeTasks)) return true;
      }
      return false;
    };

    const reconcileInner = async (
      source: string,
      wakeRunId?: string | null,
      // A status slice delivered by the watch's snapshot frame — used in place
      // of a /status fetch, making the snapshot path push-only.
      statusOverride?: ReportBackStatusResponse | null,
    ) => {
      // Stale generation (re-armed for another thread / hard-stopped / unmounted).
      if (reportBackWatchEpochRef.current !== epoch) return;
      if (consumed) return;

      // The run on screen right now is rendered by definition — record it so the
      // recents catch-up never re-attaches it after a later run replaces
      // currentRunIdRef.
      if (currentRunIdRef.current) attachedRunIdsRef.current.add(currentRunIdRef.current);

      // Latch the named run even while off-thread or mid-stream (a wake fires
      // once; pub/sub has no replay) so it attaches at stream end / return.
      enqueueReportBackRun(wakeRunId);

      // Ownership guard. In production each ChatView is its own hook instance
      // with a stable threadId, so `threadIdRef !== tid` is a belt-and-suspenders
      // identity check (real isolation is per-instance state + the
      // currentRunIdRef dedup); it only fires in the single-instance test
      // harness. isStreamingRef/inFlight prevent double-attaching.
      if (threadIdRef.current !== tid || isStreamingRef.current) return;
      if (inFlight) {
        // Don't drop this signal: the in-flight /status read predates it.
        // Latch one follow-up pass for the wrapper to drain.
        queuedReconcile = source;
        return;
      }

      // On the dispatching thread and idle: attach the queued head immediately. One
      // attach per reconcile; the attached stream's end pokes the next.
      if (await attachQueueHead([])) return;

      let status: ReportBackStatusResponse;
      if (statusOverride) {
        status = statusOverride;
      } else {
        inFlight = true;
        try {
          // Cheap report-back-only slice — skips the checkpoint /
          // background-task / share reads the full /status does.
          status = await getReportBackStatus(tid);
        } catch {
          inFlight = false;
          // A transient /status error is NOT a drained queue (the backend
          // returns a null sentinel, never `false`, when its own read fails).
          // Stay armed, and owed, since an attach may have dropped the tip:
          // the next event retries.
          setReportBackOwed(true);
          return;
        }
        inFlight = false;
        // Re-check generation/ownership after the await: the watch may have
        // been torn down or a stream may have claimed the slot while /status
        // was in flight.
        if (consumed || reportBackWatchEpochRef.current !== epoch) return;
        if (threadIdRef.current !== tid || isStreamingRef.current) return;
      }

      rememberOwed(status);
      enqueueReportBackRun(status.report_back_run_id);
      // Recent-runs catch-up (drained-run discovery): once a report-back turn
      // drains, its live pointer is deleted server-side — report_back_run_id can
      // never name it again. recent_report_back_run_ids (newest first, ~10,
      // 15-min TTL) keeps drained runs discoverable, covering wakes that fired
      // with zero subscribers. Enqueue oldest-first so turns render in dispatch
      // order; enqueue dedup skips everything already attached/rendered/queued.
      const recents = status.recent_report_back_run_ids;
      if (recents && recents.length > 0) {
        for (const rid of [...recents].reverse()) enqueueReportBackRun(rid);
      }
      // The dispatching thread's report-back slice carries no subagent tasks,
      // so the task list is empty.
      if (await attachQueueHead([])) return;

      const signal = decodeReportBackSignal(status.pending_report_back);
      if (shouldArmReportBack(signal)) setReportBackOwed(true);

      // `idle` (the backend's explicit false) → every dispatched report-back has
      // drained. Tear down — safe with respect to unrendered runs because a
      // non-empty queue would have attached above and returned; an idle signal
      // alone never discards turns that haven't rendered.
      if (signal === 'idle') {
        // Producer-undecided grace: tail-subagent writers are still open
        // (locally, or per the backend's live-writer list) — a task
        // report-back only becomes `pending` once its subagent completes, so
        // mid-run idleness proves nothing. Stay armed; a settle surfaces as a
        // wake, a snapshot, or the task-stream-end poke. A background command
        // still running holds the watch the same way, for the turn its end
        // can start, but owes nothing the tray names.
        const tasksOpen = hasOpenProducers?.() || (status.active_tasks?.length ?? 0) > 0;
        if (tasksOpen || (status.active_commands?.length ?? 0) > 0) {
          setReportBackOwed(tasksOpen);
          clearIdleConfirm();
          return;
        }
        // The backend counts a report as owed until its run ends, so idle with
        // no producer means every report has arrived: the tip drops on this
        // read, and only the subscription waits on the confirm below.
        setReportBackOwed(false);
        // No source disarms on its own read — EVERY fetch can race a server
        // registration gap (approve-path pendingness, task settle → outbox
        // enqueue, a lost `cleared` wake's silent window). One idle
        // observation schedules one confirming re-read; only a confirm that
        // still finds this branch tears down. See REPORT_BACK_IDLE_CONFIRM_MS.
        if (source !== 'idleConfirm') {
          scheduleIdleConfirm();
          return;
        }
        // Teardown veto: a signal that arrived DURING this confirm's fetch
        // (latched into queuedReconcile because inFlight was held) is newer
        // than what this pass read — a snapshot naming a run, a wake, a
        // producer event. Never consume over it; the wrapper's drain
        // re-reads fresh and re-schedules a confirm if still idle.
        if (queuedReconcile !== null) return;
        consumed = true;
        setAwaiting(false);
        stopReportBackWatch();
        return;
      }

      // Still pending but no run named yet (`pending`), or the backend can't
      // say (`unknown`/`none`): stay armed — the wake, the next snapshot, or
      // an event-driven poke resolves it, and this read supersedes any
      // pending idle-confirm. No timer budget: the watch is push-driven and
      // lives until a confirmed idle or unmount.
      clearIdleConfirm();
    };

    // Public reconcile: one pass, then drain the queued-reconcile latch (a
    // signal that arrived while a pass held `inFlight`). Bounded — each drain
    // consumes the latch; only a genuinely new mid-pass signal re-sets it.
    const reconcile = async (
      source: string,
      wakeRunId?: string | null,
      statusOverride?: ReportBackStatusResponse | null,
    ) => {
      await reconcileInner(source, wakeRunId, statusOverride);
      // `!inFlight`: when another pass holds the fetch, draining here would
      // re-latch at the inFlight check and spin the microtask queue until
      // that fetch resolves. The latch is the OWNER's to drain — its wrapper
      // re-checks this loop after its inner pass clears inFlight and returns.
      while (
        queuedReconcile !== null &&
        !consumed &&
        !inFlight &&
        reportBackWatchEpochRef.current === epoch
      ) {
        const queued = queuedReconcile;
        queuedReconcile = null;
        await reconcileInner(queued);
      }
    };

    // Subscribe to the push wake stream. The backend caps it (~30 min) and
    // transient drops happen, so onClosed re-subscribes as long as the watch
    // is armed — paced by REPORT_BACK_RESUBSCRIBE_* so a failing endpoint
    // costs rate, never wakes (each re-attach's snapshot recovers the gap).
    const subscribe = () => {
      if (reportBackWatchEpochRef.current !== epoch) return;
      connectedAt = Date.now();
      const { abort } = watchThread(
        tid,
        async (payload) => {
          const wakeRunId = payload?.run_id ?? null;
          if (wakeRunId) {
            await reconcile('wake', wakeRunId);
            return;
          }
          // needs_input wake: a dispatched analyst hit a HITL interrupt (no
          // report-back run — it hasn't completed). Refetch the batched
          // dispatch-liveness query so its card flips to needs_input now
          // instead of on the next slow poll.
          if (payload?.needs_input) {
            void queryClient.invalidateQueries({
              queryKey: queryKeys.threads.dispatchLivenessAll(),
            });
            return;
          }
          // Consumption clear: the backend affirmatively says pending state
          // was just torn down. Reconcile NOW (no register-delay — nothing is
          // coming); /status idle then drops the chip sub-second. Nothing else
          // would: the stream stays open, so there is no close-driven
          // reconcile to ride, and the re-subscribe backoff caps at 30s.
          if (payload?.cleared) {
            await reconcile('wake');
            return;
          }
          // Payload-less wake (older backend / malformed): /status reconcile
          // after a short delay so the report-back run can register.
          await new Promise((r) => setTimeout(r, 500));
          await reconcile('wake');
        },
        () => {
          // Non-deliberate close. Bail if this generation was torn down, or the
          // live abort ref is no longer ours (a newer subscribe replaced it).
          if (reportBackWatchEpochRef.current !== epoch) return;
          if (reportBackWatchAbortRef.current !== abort) return;
          reportBackWatchAbortRef.current = null;
          // Re-subscribe forever while armed, pacing by connection health: a
          // stable connection (the backend's ~30-min recycle) re-attaches
          // instantly with the delay reset; a short-lived one (flap, hard
          // failure, snapshot-then-close proxy) doubles it up to the cap.
          const lived = Date.now() - connectedAt;
          const delay =
            lived >= REPORT_BACK_STABLE_CONNECTION_MS ? 0 : resubscribeDelayMs;
          resubscribeDelayMs =
            delay === 0
              ? REPORT_BACK_RESUBSCRIBE_MIN_DELAY_MS
              : Math.min(resubscribeDelayMs * 2, REPORT_BACK_RESUBSCRIBE_MAX_DELAY_MS);
          setTimeout(() => {
            if (reportBackWatchEpochRef.current !== epoch || consumed) return;
            if (reportBackWatchAbortRef.current !== null) return; // re-armed already
            subscribe();
          }, delay);
          // Catch up NOW, not after the delay: already-named heads attach
          // immediately, and the eventual snapshot covers anything newer.
          void reconcile('close');
        },
        () => {
          // watchThread's in-loop retry re-subscribed after a transient error.
          // The fresh subscription's snapshot frame carries anything published
          // during the gap; this catch-up covers backends without snapshots.
          void reconcile('resubscribe');
        },
        async (snapshot) => {
          // State-on-attach: the backend mirrors /status?fields=report_back on
          // every (re)subscribe, making the watch gapless without a fetch.
          // Deliberately does NOT reset the re-subscribe pacing — a proxy can
          // emit the snapshot and drop the body, and resetting here would turn
          // that into an unpaced subscribe loop. Only connection LIFETIME
          // (onClosed) earns the reset.
          await reconcile('snapshot', null, snapshot);
        },
      );
      reportBackWatchAbortRef.current = abort;
    };

    subscribe();
    reportBackReconcileRef.current = reconcile;
  };

  // See {@link ReportBackWatch.arm}. `owed` is false for a catch-up arm over
  // runs that already finished, or a read that owes nothing (only commands
  // run), so it also drops a tip a live watch kept from before the view was
  // hidden.
  const arm = (
    dispatcherThreadId: string | null | undefined,
    reportBackRunId: string | null | undefined,
    pokeSource: string | null,
    read?: OwedReportsRead,
    owed: boolean | null = true,
  ) => {
    setAwaiting(true);
    if (owed !== null) setReportBackOwed(owed);
    // Left alone by an arm with no read in hand: the watch's next read names them.
    rememberOwed(read);
    startReportBackWatch(dispatcherThreadId);
    // Seed AFTER arming: a fresh arm tears down + rebuilds and would drop it.
    enqueueReportBackRun(reportBackRunId);
    if (pokeSource) void reportBackReconcileRef.current?.(pokeSource);
  };

  // Re-arm at the dispatch turn's stream end, then poke a catch-up reconcile
  // (the arm is a no-op when a watch is already live; the poke is what discovers
  // the next queued head).
  const onStreamEnd = () => {
    if (!awaitingReportBackRef.current) return;
    startReportBackWatch(reportBackWatchThreadIdRef.current ?? threadIdRef.current);
    void reportBackReconcileRef.current?.('streamEnd');
  };

  const missingRunRef = useRef<{ runId: string | null; asked: number }>({ runId: null, asked: 0 });

  // Reconnect a cached, re-shown view to a run that started while it was hidden.
  // ChatView instances stay mounted in an LRU cache (useChatViewCache), so
  // revisiting a thread does NOT remount or re-fire the thread-load effect;
  // useForeignRunCatchUp calls this on the inactive→active transition, when the
  // feed announces a run the view did not start, and again while /status
  // cannot be read. /status only carries a reconnectable run_id while a run is
  // live, so the first branch is purely the live-run path; a run that already
  // FINISHED while hidden is caught by the turn-watermark branch below it.
  const reconnectIfStaleRun = async (watched?: readonly string[] | null): Promise<boolean> => {
    if (!workspaceId || !threadId || threadId === '__default__') return true;
    // Never mid-stream or -load: a load reads the thread itself, and a reload
    // requested before it settles would restart it. The caller's busy flag is
    // React state and trails these refs, so a run it releases can still land
    // here, and it asks again.
    if (isStreamingRef.current || threadLoadingRef.current || isLoadingRef.current) return false;
    // No load has settled on this view: a new chat's first turn streams before
    // its id resolves, so its load never runs, and a failed load leaves nothing
    // either. A load reads the whole thread, which is the check itself, so
    // the check stays owed until one settles.
    if (historyLoadedKeyRef.current === null) {
      requestHistoryReload();
      return false;
    }
    let status: WorkflowStatusResponse;
    const runsNamed = latestRunEpochRef.current;
    const readWait = computerWaitReader(queryClient, threadId);
    try {
      status = await getWorkflowStatus(threadId, { timeout: STATUS_READ_TIMEOUT_MS });
    } catch (err) {
      // A thread that is gone or not the caller's answers the same next time.
      return isLastingRefusal(err);
    }
    // Re-check after the await, mirroring the pre-await guard — including
    // threadLoadingRef, so a load that starts DURING the /status fetch can't
    // race this reconnect for the message state.
    if (disposedRef.current || threadIdRef.current !== threadId) return true;
    if (isStreamingRef.current || threadLoadingRef.current || isLoadingRef.current) return false;
    // A run this view ran start to end meanwhile is newer than the read.
    if (latestRunEpochRef.current !== runsNamed) return false;
    // A turn this view did not stream moved it, and nothing else reads it here.
    setNextSummary(status.next_summary ?? null);
    readWait(status.waiting_for_computer);
    // A report-back run announced to an armed watch is the watch's, live or
    // ended: its attach does not move the turn watermark, so the full check
    // would reload over it. Each other run is announced too, so one that is
    // none of these (a steer the run missed, made a turn of its own) brings
    // the full check, which reloads for it.
    if (watched?.length && awaitingReportBackRef.current) {
      const recents = status.recent_report_back_run_ids ?? [];
      const reportBack = (rid: string) => rid === status.report_back_run_id || recents.includes(rid)
        || attachedRunIdsRef.current.has(rid) || reportBackRunQueueRef.current.includes(rid);
      if (watched.every(reportBack)) return true;
    }
    // A live report-back run is the armed watch's to attach, often at the very
    // stream end that released this check; a reload would race it and stream
    // the run twice. Seed and poke the watch instead, unless the watch already
    // counts the run as on screen and would pass it over. A turn missed besides
    // this run needs a reload, so ask again once the watch's stream ends.
    if (
      awaitingReportBackRef.current &&
      status.can_reconnect &&
      status.run_id &&
      status.run_id === status.report_back_run_id &&
      status.run_id !== currentRunIdRef.current &&
      !attachedRunIdsRef.current.has(status.run_id)
    ) {
      arm(threadId, status.run_id, 'activate', status);
      // A turn counter /status could not read hides that turn just the same.
      const rendered = lastRenderedTurnIndexRef.current;
      return rendered === null || status.latest_turn_index === rendered + 1;
    }
    if (status.can_reconnect && status.run_id && status.run_id !== currentRunIdRef.current) {
      // Full reload, NOT a bare stream attach: a live stream carries no
      // user_message event, so only a history replay can render the missed
      // turn's query row (and any turns completed while hidden). The reload
      // flow ends by reconnecting to status.run_id, which latches
      // currentRunIdRef and closes this gate against re-entry.
      requestHistoryReload();
      return false;
    }
    // Terminal staleness: the missed run already FINISHED, so the branch above
    // never opens (can_reconnect=false, no reconnectable run_id). Two signals
    // are left. A newest run whose reply is not here: a regenerate or a retry
    // elsewhere replaces a reply under the count it had. One this view streamed
    // counts as here however it ended, and a replay that draws nothing of the
    // run is not asked for again and again. And the persisted turn counter
    // diverging from what this view rendered. Divergence in EITHER direction is
    // stale: higher means turns were missed while hidden; lower means a fork/
    // edit elsewhere truncated rows this view still renders. The reload's
    // replay re-records the watermark, closing this gate against re-entry (no
    // reload loop). A null watermark has nothing to compare, so it never reads
    // as stale.
    //
    // Either reload stays owed until a later check finds it took: a failed one
    // leaves the run unlatched and the watermark where it was, so that check
    // asks for it again, while one that settled closes both gates.
    const rendered = lastRenderedTurnIndexRef.current;
    const latest = status.latest_turn_index;
    const newest = status.latest_run_id;
    if (newest && newest !== currentRunIdRef.current && !showsRun(newest)) {
      const asked = missingRunRef.current.runId === newest ? missingRunRef.current.asked : 0;
      if (asked < MISSING_RUN_RELOADS) {
        missingRunRef.current = { runId: newest, asked: asked + 1 };
        requestHistoryReload();
        return false;
      }
    }
    if (typeof latest === 'number' && rendered !== null && latest !== rendered) {
      requestHistoryReload();
      return false;
    }
    // The backend sends no count for a thread without turns and for a read that
    // failed. Every first turn writes its count, so only a thread that has never
    // run can be the first; anywhere else the missing count may hide a missed
    // turn, and the check asks again once the rest of it has run. A backend that
    // predates the count sends no field at all, which asking again can't change,
    // so that settles as it did before the count existed.
    const settled = latest === undefined || typeof latest === 'number' || status.status === 'idle';
    // No live run, but this re-activated dispatching thread still has work pending.
    // Without this, a report-back finished while hidden would never stream —
    // the hidden view holds no watch to hear it.
    if (shouldArmForStatus(status)) {
      arm(threadId, status.report_back_run_id ?? null, 'activate', status, reportOwedForStatus(status));
      return settled;
    }
    // Everything drained while hidden (explicit idle) but the recents list names
    // runs this instance never attached nor rendered — the watch died early and
    // the turns are missing from the transcript. Arm + poke: the reconcile's
    // idle-with-recents path attaches them in order, then tears down.
    const recents = status.recent_report_back_run_ids;
    if (
      recents?.some(
        (rid) => !attachedRunIdsRef.current.has(rid) && rid !== currentRunIdRef.current,
      )
    ) {
      arm(threadId, status.report_back_run_id, 'activate', status, false);
    }
    return settled;
  };

  // The watch survives thread navigation, so the host's thread-load effect can't
  // own its teardown. Stop it only when the chat hook itself unmounts.
  // A catch-up read in flight at unmount must not arm a watch nothing would stop.
  const disposedRef = useRef(false);
  useEffect(() => {
    disposedRef.current = false;
    return () => {
      disposedRef.current = true;
      stopReportBackWatch();
      awaitingReportBackRef.current = false;
    };
  }, []);

  // The closures above are recreated each render ON PURPOSE (fresh injected
  // deps), but their identities must not leak: the host lists what this hook
  // returns in useCallback deps whose results flow into memo()'d transcript
  // components, so a per-render identity re-renders every bubble on every
  // stream chunk. Delegate through a latest-impl ref behind stable facades.
  const implRef = useRef({ arm, markRunsRendered, onStreamEnd, reconnectIfStaleRun });
  implRef.current = { arm, markRunsRendered, onStreamEnd, reconnectIfStaleRun };

  const armStable = useCallback(
    (
      dispatcherThreadId: string | null | undefined,
      reportBackRunId: string | null | undefined,
      pokeSource: string | null,
      read?: OwedReportsRead,
      owed?: boolean | null,
    ) => implRef.current.arm(dispatcherThreadId, reportBackRunId, pokeSource, read, owed),
    [],
  );
  const markRunsRenderedStable = useCallback(
    (runIds: string[] | null | undefined) => implRef.current.markRunsRendered(runIds),
    [],
  );
  const onStreamEndStable = useCallback(() => implRef.current.onStreamEnd(), []);
  const reconnectIfStaleRunStable = useCallback(
    (watched?: readonly string[] | null) => implRef.current.reconnectIfStaleRun(watched),
    [],
  );

  // The names show only under the tip, which also moves without a read that
  // names anyone: an attach drops it, a failed read raises it.
  const tipThreads = reportBackOwed && owedThreads?.length ? owedThreads : null;
  const tipKinds = reportBackOwed ? owedKinds : null;

  return useMemo(
    () => ({
      awaitingReportBack,
      reportBackOwed,
      owedThreads: tipThreads,
      owedKinds: tipKinds,
      arm: armStable,
      markRunsRendered: markRunsRenderedStable,
      onStreamEnd: onStreamEndStable,
      reconnectIfStaleRun: reconnectIfStaleRunStable,
    }),
    [awaitingReportBack, reportBackOwed, tipThreads, tipKinds, armStable, markRunsRenderedStable, onStreamEndStable, reconnectIfStaleRunStable],
  );
}

function sameKinds(a: OwedReportKind[] | null, b: OwedReportKind[]): boolean {
  return !!a && a.length === b.length && a.every((kind, i) => kind === b[i]);
}

function sameOwedThreads(a: ReportBackOwedThread[] | null, b: ReportBackOwedThread[] | null): boolean {
  if (a === b) return true;
  if (!a || !b || a.length !== b.length) return false;
  return a.every((x, i) => {
    const y = b[i];
    return x.thread_id === y.thread_id && x.workspace_id === y.workspace_id
      && x.workspace_name === y.workspace_name && x.title === y.title;
  });
}
