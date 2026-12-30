/**
 * v2 mux client contract locks (STREAM_CONTRACT_V2.md, client side): frame
 * projection, applied high-water dedup across replays, positive closure
 * (drain predecessor vs live successor), resync semantics, main-lane
 * silence, and detach never signalling completion.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';

interface Conn {
  threadId: string;
  cursors: string | null;
  sinceAge: number;
  openTurn: boolean;
  push: (sse: string) => void;
  close: () => void;
  signal: AbortSignal;
}
const conns: Conn[] = [];
// When set, the next connection attempts reject with this error instead of
// connecting (drives the HTTP-status disposal contract).
let nextError: { status?: number } | null = null;

vi.mock('../../../utils/api', () => ({
  openThreadMuxStream: (
    threadId: string,
    cursors: string | null,
    onChunk: (chunk: Uint8Array) => void,
    signal: AbortSignal,
    sinceAgeS?: number,
    openTurn?: boolean,
  ) => {
    if (nextError) return Promise.reject(nextError);
    return new Promise<boolean>((resolve) => {
      // The real fetch rejects on abort; resolving is close enough for the
      // loop (abort is checked via the signal, not the settle path).
      signal.addEventListener('abort', () => resolve(false));
      conns.push({
        threadId,
        cursors,
        sinceAge: sinceAgeS ?? 0,
        openTurn: !!openTurn,
        push: (sse) => onChunk(new TextEncoder().encode(sse)),
        close: () => resolve(true),
        signal,
      });
    });
  },
}));

import { ThreadMuxSlot, ThreadStreamMux, type ThreadMuxSink } from '../threadStreamMux';
import type { TaskRunFacts } from '../../subagents/taskRuns';

const chanOpen = (rid: string, lane: string, mode = 'replay', started?: number) =>
  `event: chan_open\ndata: ${JSON.stringify({ chan: `run:${rid}`, lane, mode, ...(started != null ? { started } : {}) })}\n\n`;

const chanClose = (rid: string, reason: string, extra: Record<string, unknown> = {}) =>
  `event: chan_close\ndata: ${JSON.stringify({ chan: `run:${rid}`, reason, ...extra })}\n\n`;

const taskFrame = (rid: string, lane: string, entry: string, seq: number, content: string) =>
  `id: run:${rid}#${entry}\nevent: message_chunk\ndata: ${JSON.stringify({
    run_id: rid,
    seq: entry,
    lane,
    type: 'message_chunk',
    payload: { seq, event: 'message_chunk', data: { agent: lane, content } },
  })}\n\n`;

const runEnd = (rid: string, lane: string, entry: string, outcome: string) =>
  `id: run:${rid}#${entry}\nevent: run_end\ndata: ${JSON.stringify({
    run_id: rid,
    seq: entry,
    lane,
    type: 'run_end',
    payload: { outcome },
  })}\n\n`;

function makeSink() {
  const events: Array<Record<string, unknown>> = [];
  const opens: string[] = [];
  const closures: Array<{ taskId: string; outcome: string | null }> = [];
  const resyncs = { count: 0 };
  const sink: ThreadMuxSink = {
    onTaskEvent: (ev) => events.push(ev),
    onTaskRunOpened: (taskId) => opens.push(taskId),
    onTaskRunClosed: (taskId, outcome) => closures.push({ taskId, outcome }),
    onResyncRequired: () => {
      resyncs.count += 1;
    },
  };
  return { sink, events, opens, closures, resyncs };
}

async function connected(atLeast: number): Promise<Conn> {
  // Reconnects sit behind the loop's real-timer backoff (1s first retry).
  for (let i = 0; i < 60 && conns.length < atLeast; i++) {
    await new Promise((r) => setTimeout(r, 100));
  }
  expect(conns.length).toBeGreaterThanOrEqual(atLeast);
  return conns[atLeast - 1];
}

let threadN = 0;
const freshThread = () => `t-${++threadN}`;

beforeEach(() => {
  conns.length = 0;
  nextError = null;
});

describe('ThreadStreamMux (v2 contract client)', () => {
  it('projects task frames to the v1 SSE event shape and closes positively', async () => {
    const tid = freshThread();
    const { sink, events, closures } = makeSink();
    const mux = new ThreadStreamMux(tid);
    mux.attach(sink);
    const c = await connected(1);
    expect(c.cursors).toBeNull();

    c.push(chanOpen('r1', 'task:t1'));
    expect(mux.openTaskIds().has('t1')).toBe(true);
    c.push(taskFrame('r1', 'task:t1', '5-0', 1, 'hello'));
    expect(events).toHaveLength(1);
    expect(events[0]).toMatchObject({
      event: 'message_chunk',
      agent: 'task:t1',
      content: 'hello',
      thread_id: tid,
      _eventId: 1,
    });

    c.push(runEnd('r1', 'task:t1', '6-0', 'completed'));
    expect(events).toHaveLength(1); // run_end is transport, not content
    c.push(chanClose('r1', 'terminal'));
    expect(closures).toEqual([{ taskId: 't1', outcome: 'completed' }]);
    expect(mux.openTaskIds().size).toBe(0);
    mux.detach();
  });

  it('reports a running task run opening, never a settled drain or the main lane', async () => {
    // Stream end reads the open channels once; a task the mux admits after
    // that read reaches the sink only through this edge.
    const tid = freshThread();
    const { sink, opens } = makeSink();
    const mux = new ThreadStreamMux(tid);
    mux.attach(sink);
    const c = await connected(1);
    c.push(chanOpen('rM', 'main'));
    c.push(chanOpen('rA', 'task:t1', 'drain', 1000));
    c.push(chanOpen('rB', 'task:t2', 'replay', 2000));
    c.push(chanOpen('rC', 'task:t3', 'resume', 3000));
    expect(opens).toEqual(['t2', 't3']);
    mux.detach();
  });

  it('reconnects with the run cursor and dedups a replay-from-0', async () => {
    const tid = freshThread();
    const { sink, events } = makeSink();
    const mux = new ThreadStreamMux(tid);
    mux.attach(sink);
    const c1 = await connected(1);
    c1.push(chanOpen('r1', 'task:t1'));
    c1.push(taskFrame('r1', 'task:t1', '1-0', 1, 'a'));
    c1.push(taskFrame('r1', 'task:t1', '2-0', 2, 'b'));
    c1.close(); // torn socket

    const c2 = await connected(2);
    expect(c2.cursors).toBe('run:r1#2-0');
    // Server replays from 0 anyway (e.g. cursor ignored after re-seed):
    // already-applied entries must not reach the sink twice.
    c2.push(chanOpen('r1', 'task:t1'));
    c2.push(taskFrame('r1', 'task:t1', '1-0', 1, 'a'));
    c2.push(taskFrame('r1', 'task:t1', '2-0', 2, 'b'));
    c2.push(taskFrame('r1', 'task:t1', '3-0', 3, 'c'));
    expect(events.map((e) => e.content)).toEqual(['a', 'b', 'c']);
    mux.detach();
  }, 15000);

  it('marks frames as replay until the channel reports caught up', async () => {
    const tid = freshThread();
    const { sink, events } = makeSink();
    const mux = new ThreadStreamMux(tid);
    mux.attach(sink);
    const c1 = await connected(1);
    c1.push(chanOpen('r1', 'task:t1'));
    c1.push(taskFrame('r1', 'task:t1', '1-0', 1, 'a'));
    c1.push(`event: chan_caught_up\ndata: ${JSON.stringify({ chan: 'run:r1' })}\n\n`);
    c1.push(taskFrame('r1', 'task:t1', '2-0', 2, 'b'));
    expect(events.map((e) => [e.content, e._replay])).toEqual([['a', true], ['b', undefined]]);
    mux.detach();
  }, 15000);

  it('drain-closing a predecessor run is not task-terminal while the successor is open', async () => {
    const tid = freshThread();
    const { sink, events, closures } = makeSink();
    const mux = new ThreadStreamMux(tid);
    mux.attach(sink);
    const c = await connected(1);
    c.push(chanOpen('rA', 'task:t1', 'drain', 1000));
    c.push(chanOpen('rB', 'task:t1', 'replay', 2000));
    // Drain-channel frames are stamped so the sink can skip content the
    // client already projected from history; live frames are not. The
    // server-declared run start rides along so the sink can drop runs at
    // or before its history watermark.
    c.push(taskFrame('rA', 'task:t1', '1-0', 1, 'backlog'));
    c.push(taskFrame('rB', 'task:t1', '1-0', 1, 'live'));
    expect(
      events.map((e) => [e.content, e._drain === true, e._runStartedMs]),
    ).toEqual([
      ['backlog', true, 1000],
      ['live', false, undefined],
    ]);
    c.push(chanClose('rA', 'terminal', { outcome: 'completed' }));
    expect(closures).toEqual([]); // successor still open
    c.push(chanClose('rB', 'terminal', { outcome: 'cancelled' }));
    expect(closures).toEqual([{ taskId: 't1', outcome: 'cancelled' }]);
    mux.detach();
  });

  it('says a main run closed once the server closed it, a Stop from this tab included', async () => {
    const tid = freshThread();
    const { sink, closures } = makeSink();
    const mainClosures: Array<string | null> = [];
    const mux = new ThreadStreamMux(tid);
    mux.attach({ ...sink, onMainRunClosed: (outcome) => mainClosures.push(outcome) });
    const c = await connected(1);
    c.push(chanOpen('rm', 'main'));
    c.push(runEnd('rm', 'main', '2-0', 'cancelled'));
    expect(mainClosures).toEqual([]);
    c.push(chanClose('rm', 'terminal'));
    expect(mainClosures).toEqual(['cancelled']);
    expect(closures).toEqual([]);
    mux.detach();
  });

  it('drops main-lane frames (the foreground POST owns that transcript)', async () => {
    const tid = freshThread();
    const { sink, events } = makeSink();
    const mux = new ThreadStreamMux(tid);
    mux.attach(sink);
    const c = await connected(1);
    c.push(chanOpen('rm', 'main'));
    c.push(taskFrame('rm', 'main', '1-0', 1, 'main content'));
    expect(events).toEqual([]);
    expect(mux.openTaskIds().size).toBe(0); // main lane is not a task
    mux.detach();
  });

  it('resync_required reconnects without the cursor but keeps the dedup high-water', async () => {
    const tid = freshThread();
    const { sink, events } = makeSink();
    const mux = new ThreadStreamMux(tid);
    mux.attach(sink);
    const c1 = await connected(1);
    c1.push(chanOpen('r1', 'task:t1'));
    c1.push(taskFrame('r1', 'task:t1', '4-0', 4, 'd'));
    c1.push(chanClose('r1', 'resync_required'));
    c1.close();

    const c2 = await connected(2);
    expect(c2.cursors).toBeNull(); // cursor dropped
    c2.push(chanOpen('r1', 'task:t1'));
    // Replay reaches only entries the stream still has; anything at or
    // below the applied high-water dedups (bounded hole, never duplicates).
    c2.push(taskFrame('r1', 'task:t1', '4-0', 4, 'd'));
    c2.push(taskFrame('r1', 'task:t1', '9-0', 9, 'e'));
    expect(events.map((e) => e.content)).toEqual(['d', 'e']);
    mux.detach();
  }, 15000);

  it("task outcome is the latest live run's, even when a predecessor drain closes last", async () => {
    const tid = freshThread();
    const { sink, closures } = makeSink();
    const mux = new ThreadStreamMux(tid);
    mux.attach(sink);
    const c = await connected(1);
    c.push(chanOpen('rA', 'task:t1', 'drain', 1000));
    c.push(chanOpen('rB', 'task:t1', 'replay', 2000));
    // Short successor settles first; its closure is suppressed while the
    // predecessor backlog drains — but its outcome must still win.
    c.push(chanClose('rB', 'terminal', { outcome: 'cancelled' }));
    expect(closures).toEqual([]);
    c.push(chanClose('rA', 'terminal', { outcome: 'completed' }));
    expect(closures).toEqual([{ taskId: 't1', outcome: 'cancelled' }]);
    mux.detach();
  });

  it("start order decides the outcome when every channel is a drain (reconnect after both settled)", async () => {
    const tid = freshThread();
    const { sink, closures } = makeSink();
    const mux = new ThreadStreamMux(tid);
    mux.attach(sink);
    const c = await connected(1);
    // Post-outage shape: both runs settled while disconnected, so both
    // re-open as drain — liveness can't order them, run start must.
    c.push(chanOpen('rA', 'task:t1', 'drain', 1000));
    c.push(chanOpen('rB', 'task:t1', 'drain', 2000));
    c.push(chanClose('rB', 'terminal', { outcome: 'cancelled' }));
    expect(closures).toEqual([]);
    c.push(chanClose('rA', 'terminal', { outcome: 'completed' }));
    expect(closures).toEqual([{ taskId: 't1', outcome: 'cancelled' }]);
    mux.detach();
  });

  it('a sink throw poisons the connection: later frames are ignored and the mux reconnects to redeliver', async () => {
    const tid = freshThread();
    const events: Array<Record<string, unknown>> = [];
    const closures: Array<{ taskId: string; outcome: string | null }> = [];
    let poisoned = true;
    const sink: ThreadMuxSink = {
      onTaskEvent: (ev) => {
        if (ev.content === 'poison' && poisoned) {
          poisoned = false;
          throw new Error('reducer bug');
        }
        events.push(ev);
      },
      onTaskRunOpened: () => {},
      onTaskRunClosed: (taskId, outcome) => closures.push({ taskId, outcome }),
    };
    const mux = new ThreadStreamMux(tid);
    mux.attach(sink);
    const c1 = await connected(1);
    c1.push(chanOpen('r1', 'task:t1'));
    c1.push(taskFrame('r1', 'task:t1', '4-0', 4, 'ok'));
    c1.push(taskFrame('r1', 'task:t1', '5-0', 5, 'poison')); // throws → self-poison
    expect(events.map((e) => e.content)).toEqual(['ok']);
    expect(c1.signal.aborted).toBe(true); // the mux tore the socket itself
    // The torn connection's tail — a run_end above all — must not advance
    // the cursor past the undelivered entry or close the channel over it.
    c1.push(runEnd('r1', 'task:t1', '6-0', 'completed'));
    c1.push(chanClose('r1', 'terminal'));
    expect(closures).toEqual([]);

    const c2 = await connected(2);
    // Exclusive resume must NOT acknowledge the undelivered entry — the
    // server has to resend it, and delivery then succeeds.
    expect(c2.cursors).toBe('run:r1#4-0');
    // The discarded tail may have held control announces this mux never
    // applied: with no pre-connection horizon floor to roll back to, the
    // reconnect declares an untrusted (over-cap) age so the server answers
    // with a thread resync.
    expect(c2.sinceAge).toBeGreaterThan(600);
    c2.push(chanOpen('r1', 'task:t1', 'resume'));
    c2.push(taskFrame('r1', 'task:t1', '5-0', 5, 'poison'));
    expect(events.map((e) => e.content)).toEqual(['ok', 'poison']);
    c2.push(runEnd('r1', 'task:t1', '6-0', 'completed'));
    c2.push(chanClose('r1', 'terminal'));
    expect(closures).toEqual([{ taskId: 't1', outcome: 'completed' }]);
    mux.detach();
  }, 15000);

  it('an untrusted declaration survives an empty EOF and discharges only on the delivered thread resync', async () => {
    const tid = freshThread();
    let poisoned = true;
    const resyncs = { count: 0 };
    const sink: ThreadMuxSink = {
      onTaskEvent: () => {
        if (poisoned) {
          poisoned = false;
          throw new Error('reducer bug');
        }
      },
      onTaskRunOpened: () => {},
      onTaskRunClosed: () => {},
      onResyncRequired: () => {
        resyncs.count += 1;
      },
    };
    const mux = new ThreadStreamMux(tid);
    mux.attach(sink); // no snapshot → a tear here is floorless
    const c1 = await connected(1);
    c1.push(chanOpen('r1', 'task:t1'));
    c1.push(taskFrame('r1', 'task:t1', '1-0', 1, 'x')); // throws → poison
    expect(c1.signal.aborted).toBe(true);

    // The reconnect declares the untrusted age — but this connection EOFs
    // cleanly before any SSE line (e.g. a proxy ended the body early).
    const c2 = await connected(2);
    expect(c2.sinceAge).toBeGreaterThan(600);
    c2.close();

    // An unanswered declaration is not spent: it must re-arm.
    const c3 = await connected(3);
    expect(c3.sinceAge).toBeGreaterThan(600);
    // Only the server's delivered thread resync discharges it…
    c3.push(`event: resync_required\ndata: ${JSON.stringify({ scope: 'thread' })}\n\n`);
    expect(resyncs.count).toBe(1);
    c3.close();

    // …after which the next connect is back to a normal age.
    const c4 = await connected(4);
    expect(c4.sinceAge).toBeLessThan(600);
    mux.detach();
  }, 20000);

  it('4xx disposes the mux, but 401 keeps retrying and heals', async () => {
    const t403 = freshThread();
    nextError = { status: 403 };
    const m403 = new ThreadStreamMux(t403);
    m403.attach(makeSink().sink);
    for (let i = 0; i < 40 && m403.serves(t403); i++) {
      await new Promise((r) => setTimeout(r, 50));
    }
    expect(m403.serves(t403)).toBe(false); // permanent rejection → disposed

    const t401 = freshThread();
    nextError = { status: 401 };
    const m401 = new ThreadStreamMux(t401);
    m401.attach(makeSink().sink);
    await new Promise((r) => setTimeout(r, 300));
    expect(m401.serves(t401)).toBe(true); // transient auth → still alive
    nextError = null; // token refreshed
    await connected(1); // …and the loop reconnects on its own
    m401.detach();
  }, 15000);

  it("a later-started live run's outcome wins even when the predecessor's backlog closes last", async () => {
    const tid = freshThread();
    const { sink, closures } = makeSink();
    const mux = new ThreadStreamMux(tid);
    mux.attach(sink);
    const c = await connected(1);
    // Both channels are LIVE (e.g. a seeded-open predecessor with a large
    // replay backlog, and its successor announced after it). Batched reads
    // let the short successor close first; the predecessor's stale outcome
    // must not overwrite it when its backlog finally drains.
    c.push(chanOpen('rA', 'task:t1', 'replay', 1000));
    c.push(chanOpen('rB', 'task:t1', 'replay', 2000));
    c.push(chanClose('rB', 'terminal', { outcome: 'cancelled' }));
    expect(closures).toEqual([]); // predecessor still draining
    c.push(chanClose('rA', 'terminal', { outcome: 'completed' }));
    expect(closures).toEqual([{ taskId: 't1', outcome: 'cancelled' }]);
    mux.detach();
  });

  it('thread-scoped resync_required asks the sink to reload; chan-scoped does not', async () => {
    const tid = freshThread();
    const { sink, resyncs } = makeSink();
    const mux = new ThreadStreamMux(tid);
    mux.attach(sink);
    const c = await connected(1);
    // Chan-scoped bare notice (precedes a chan_close) is not a reload ask.
    c.push(chanOpen('r1', 'task:t1'));
    c.push(`event: resync_required\ndata: ${JSON.stringify({ chan: 'run:r1' })}\n\n`);
    expect(resyncs.count).toBe(0);
    // Thread-scoped (chan-less): the horizon outran the catch-up window.
    c.push(`event: resync_required\ndata: ${JSON.stringify({ scope: 'thread' })}\n\n`);
    expect(resyncs.count).toBe(1);
    mux.detach();
  });

  it('carries the knowledge-horizon age to the server on connect', async () => {
    const tid = freshThread();
    const mux = new ThreadStreamMux(tid);
    // The caller's status/history snapshot was 30s before the socket —
    // the server must widen its settled-run window by that lag.
    mux.attach(makeSink().sink, Date.now() - 30_000);
    const c = await connected(1);
    expect(c.sinceAge).toBeGreaterThanOrEqual(29);
    expect(c.sinceAge).toBeLessThan(120);
    mux.detach();
  });

  it.each([
    ['still counts the gap after half a resync', 'event: resync_required\n', false],
    ['closes the gap at a keepalive', ': ping\n\n', true],
  ])('%s, when that is all a connection brought', async (_, sent, heard) => {
    const mux = new ThreadStreamMux(freshThread());
    mux.attach(makeSink().sink, Date.now() - 650_000);
    const c1 = await connected(1);
    c1.push(sent);
    c1.close();
    // The age is what makes the server ask for a reload, so it must still say
    // how far behind the page is when the ask itself was cut off.
    const c2 = await connected(2);
    if (heard) expect(c2.sinceAge).toBeLessThan(60);
    else expect(c2.sinceAge).toBeGreaterThan(600);
    mux.detach();
  });

  it('detach never signals completion and disposes the mux', async () => {
    const tid = freshThread();
    const { sink, closures } = makeSink();
    const mux = new ThreadStreamMux(tid);
    mux.attach(sink);
    const c = await connected(1);
    c.push(chanOpen('r1', 'task:t1'));
    mux.detach();
    expect(closures).toEqual([]);
    expect(c.signal.aborted).toBe(true);
    expect(mux.serves(tid)).toBe(false);
  });
});

/**
 * A run's facts reach the sink as the server wrote them, each under the run
 * it describes: its ledger start at the open, the launch that started it and
 * its model at `lane_open`, its finish from `run_end` or the terminal close.
 * Each frame carries its capture time from the record, since a replayed
 * backlog is all delivered at once.
 */
describe('ThreadStreamMux: run facts and frame times', () => {
  const v2 = (rid: string, lane: string, entry: string, type: string, payload: Record<string, unknown>) =>
    `id: run:${rid}#${entry}\nevent: ${type}\ndata: ${JSON.stringify({ run_id: rid, seq: entry, lane, type, payload })}\n\n`;

  function factSink() {
    const opened: string[] = [];
    const closed: Array<[string, string | null]> = [];
    const runs: Array<[string, string, TaskRunFacts]> = [];
    const events: Array<Record<string, unknown>> = [];
    const sink: ThreadMuxSink = {
      onTaskEvent: (ev) => events.push(ev),
      onTaskRunOpened: (taskId) => opened.push(taskId),
      onTaskRun: (taskId, runId, facts) => runs.push([taskId, runId, facts]),
      onTaskRunClosed: (taskId, outcome) => closed.push([taskId, outcome]),
    };
    return { sink, opened, closed, runs, events };
  }

  it('reports a run\'s ledger bounds and the launch that started it, under the run', async () => {
    const { sink, opened, closed, runs, events } = factSink();
    const mux = new ThreadStreamMux(freshThread());
    mux.attach(sink);
    const c = await connected(1);
    c.push(chanOpen('r1', 'task:t1', 'replay', 1_000));
    c.push(v2('r1', 'task:t1', '1-0', 'lane_open', { task_id: 't1', launch_tool_call_id: 'launch-1' }));
    c.push(v2('r1', 'task:t1', '2-0', 'tool_calls', {
      seq: 1, event: 'tool_calls', ts: 1.25, data: { agent: 'task:t1', tool_calls: [] },
    }));
    c.push(v2('r1', 'task:t1', '3-0', 'run_end', { outcome: 'completed', finished: 4_000 }));
    c.push(chanClose('r1', 'terminal'));

    expect(opened).toEqual(['t1']);
    expect(events).toHaveLength(1);
    expect(events[0]._atMs).toBe(1_250);
    expect(runs).toEqual([
      ['t1', 'r1', { startedAtMs: 1_000 }],
      ['t1', 'r1', { launchToolCallId: 'launch-1' }],
      ['t1', 'r1', { finishedAtMs: 4_000 }],
    ]);
    expect(closed).toEqual([['t1', 'completed']]);
    mux.detach();
  });

  it('takes the finish from the row when the close comes without a run_end', async () => {
    // The writer died between its terminal CAS and the run_end append.
    const { sink, closed, runs } = factSink();
    const mux = new ThreadStreamMux(freshThread());
    mux.attach(sink);
    const c = await connected(1);
    c.push(chanOpen('r1', 'task:t1', 'replay', 1_000));
    c.push(chanClose('r1', 'terminal', { outcome: 'error', finished: 2_500 }));
    expect(runs.at(-1)).toEqual(['t1', 'r1', { finishedAtMs: 2_500 }]);
    expect(closed).toEqual([['t1', 'error']]);
    mux.detach();
  });

  it('reports a predecessor draining under an open successor as itself', async () => {
    // The task's close speaks for its latest run; the predecessor's facts go
    // under its own run id, so they cannot land on the successor.
    const { sink, closed, runs } = factSink();
    const mux = new ThreadStreamMux(freshThread());
    mux.attach(sink);
    const c = await connected(1);
    c.push(chanOpen('rA', 'task:t1', 'drain', 1_000));
    c.push(v2('rA', 'task:t1', '1-0', 'lane_open', { task_id: 't1', launch_tool_call_id: 'launch-1' }));
    c.push(chanOpen('rB', 'task:t1', 'replay', 5_000));
    c.push(v2('rB', 'task:t1', '1-0', 'lane_open', { task_id: 't1', launch_tool_call_id: 'launch-2' }));
    c.push(chanClose('rA', 'terminal', { outcome: 'completed', finished: 3_000 }));

    expect(runs).toEqual([
      ['t1', 'rA', { startedAtMs: 1_000 }],
      ['t1', 'rA', { launchToolCallId: 'launch-1' }],
      ['t1', 'rB', { startedAtMs: 5_000 }],
      ['t1', 'rB', { launchToolCallId: 'launch-2' }],
      ['t1', 'rA', { finishedAtMs: 3_000 }],
    ]);
    expect(closed).toEqual([]);

    c.push(chanClose('rB', 'terminal', { outcome: 'completed', finished: 8_000 }));
    expect(runs.at(-1)).toEqual(['t1', 'rB', { finishedAtMs: 8_000 }]);
    expect(closed).toEqual([['t1', 'completed']]);
    mux.detach();
  });

  it('reports the model a run opened with before any of its content', async () => {
    const glm = { id: 'glm-5.3-cn', provider: 'z-ai-cn' };
    const { sink, runs, events } = factSink();
    const mux = new ThreadStreamMux(freshThread());
    mux.attach(sink);
    const c = await connected(1);
    c.push(chanOpen('r1', 'task:t1', 'replay', 1_000));
    c.push(v2('r1', 'task:t1', '1-0', 'lane_open', {
      task_id: 't1', launch_tool_call_id: 'launch-1', model: glm,
    }));
    expect(runs.at(-1)).toEqual(['t1', 'r1', { launchToolCallId: 'launch-1', model: glm }]);
    expect(events).toHaveLength(0);
    mux.detach();
  });

  it('reports no model for a run on its launcher\'s', async () => {
    const { sink, runs } = factSink();
    const mux = new ThreadStreamMux(freshThread());
    mux.attach(sink);
    const c = await connected(1);
    c.push(chanOpen('r1', 'task:t1', 'replay', 1_000));
    c.push(v2('r1', 'task:t1', '1-0', 'lane_open', { task_id: 't1', launch_tool_call_id: 'launch-1' }));
    c.push(chanClose('r1', 'terminal', { outcome: 'completed', finished: 4_000 }));
    expect(runs.some(([, , facts]) => 'model' in facts)).toBe(false);
    mux.detach();
  });
});

describe('ThreadMuxSlot', () => {
  it('a released slot starts a mux of its own, which asks for the open turn again', async () => {
    // A view whose load skipped mid-stream holds the mux that already served
    // the turn's settled runs. The load that rebuilds its cards as running
    // releases it, and only a drain of those runs closes the cards again.
    const tid = freshThread();
    const slot = new ThreadMuxSlot();
    const first = makeSink();
    slot.attach(tid, first.sink);
    const a = await connected(1);
    expect(a.openTurn).toBe(true);
    a.push('event: attached\ndata: {}\n\n');
    a.push(chanOpen('r1', 'task:t1', 'drain'));
    a.push(chanClose('r1', 'terminal', { outcome: 'completed' }));
    expect(first.closures).toEqual([{ taskId: 't1', outcome: 'completed' }]);
    slot.attach(tid, first.sink);
    expect(conns.length).toBe(1);

    slot.release();
    expect(a.signal.aborted).toBe(true);
    const second = makeSink();
    slot.attach(tid, second.sink);
    const b = await connected(2);
    expect(b.openTurn).toBe(true);
    b.push(chanOpen('r1', 'task:t1', 'drain'));
    b.push(chanClose('r1', 'terminal', { outcome: 'completed' }));
    expect(second.closures).toEqual([{ taskId: 't1', outcome: 'completed' }]);
    slot.release();
  });

  it('an unmounted slot opens no socket until it mounts again', async () => {
    // An unmounted view's turn reader runs on and attaches the tasks it
    // launches; nothing reads what a socket opened for it would deliver.
    const tid = freshThread();
    const slot = new ThreadMuxSlot();
    slot.attach(tid, makeSink().sink);
    const a = await connected(1);
    slot.unmount();
    expect(a.signal.aborted).toBe(true);
    slot.attach(tid, makeSink().sink);
    expect(conns.length).toBe(1);
    expect(slot.openTaskIds(tid)).toEqual(new Set());

    slot.mount();
    slot.attach(tid, makeSink().sink);
    await connected(2);
    slot.release();
  });

  it('a slot attached for another thread ends the mux it held', async () => {
    const slot = new ThreadMuxSlot();
    const t1 = freshThread();
    slot.attach(t1, makeSink().sink);
    const a = await connected(1);
    a.push(chanOpen('r1', 'task:t1'));
    expect(slot.openTaskIds(t1)).toEqual(new Set(['t1']));
    const t2 = freshThread();
    expect(slot.openTaskIds(t2)).toEqual(new Set());
    slot.attach(t2, makeSink().sink);
    expect(a.signal.aborted).toBe(true);
    expect((await connected(2)).threadId).toBe(t2);
    slot.release();
  });
});
