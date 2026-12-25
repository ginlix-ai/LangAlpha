/**
 * Opening a finished thread: how long after the replay's last byte the newest
 * reply is on screen, how long until the older turns are above it, and whether
 * the newest reply moved while they went in.
 * Off by default; flags and invocations are in e2e/perf/README.md.
 */
import { mockAPI, test, expect } from '../fixtures.js';
import { sseEvents } from '../helpers/mockResponses.js';
import { TH, chatViewOverrides } from '../helpers/chatScenario.js';
import { buildReply } from './streamFixture.js';
import { label, writeRun } from './run.js';

const CPU_RATE = Number(process.env.PERF_CPU || 4);
const TURNS = Number(process.env.PERF_TURNS || 20);
const SECTIONS = Number(process.env.PERF_SECTIONS || 3);
// A desktop fills in this many turns on its own (HISTORY_PAGE_TURNS).
const FILLED_TURNS = Math.min(TURNS, 20);

const marker = (turn) => `REPLY-${turn}-ENDS`;

/** One finished turn as the replay sends it. */
function turnEvents(turn) {
  const at = Date.UTC(2026, 0, 1) + turn * 600_000;
  const question = sseEvents.userMessage(`Question ${turn}: how does the setup look now?`, turn);
  Object.assign(question.data, {
    run_id: `run-${turn}`,
    timestamp: new Date(at).toISOString(),
    run_completed_at: new Date(at + 90_000).toISOString(),
  });
  const call = `toolu_t${turn}`;
  return [
    question,
    sseEvents.messageChunk('start', 'reasoning_signal', turn),
    sseEvents.messageChunk('Pull the last quarters and compare the margins.', 'reasoning', turn),
    sseEvents.messageChunk('complete', 'reasoning_signal', turn),
    sseEvents.toolCalls([{ name: 'bash', args: { command: `echo ${turn}` }, id: call }], turn),
    sseEvents.finishToolCalls(turn),
    sseEvents.toolCallResult(call, 'ok', null, turn),
    sseEvents.messageChunk(`${buildReply(SECTIONS)} ${marker(turn)}`, 'text', turn),
    sseEvents.finishStop(turn),
  ];
}

/** The page the server would send for these query params, whole turns only. */
function replayPage(params) {
  const end = params.has('before_turn') ? Number(params.get('before_turn')) : TURNS;
  const first = Math.max(0, end - Number(params.get('limit') ?? TURNS));
  const events = [{ event: 'history_page', data: { first_turn_index: first, has_more: first > 0 } }];
  for (let turn = first; turn < end; turn++) events.push(...turnEvents(turn));
  events.push(sseEvents.replayDone());
  return events.map((e, i) => `id: ${i + 1}\nevent: ${e.event}\ndata: ${JSON.stringify(e.data)}\n\n`).join('');
}

/**
 * Runs in the page: notes the first painted frame that shows the newest reply
 * in the transcript's view and the first that holds the oldest turn owed, every
 * task over 50 ms, and where the newest reply's end sits in each frame from the
 * first one showing it.
 */
function installOpenProbe({ newest, oldest }) {
  const probe = { newestAt: null, filledAt: null, tops: [], longTasks: [] };
  window.__open = probe;
  // The app's chunks fill the default buffer before the replay is asked for.
  performance.setResourceTimingBufferSize(5000);
  new PerformanceObserver((list) => {
    for (const e of list.getEntries()) probe.longTasks.push({ start: e.startTime, ms: e.duration });
  }).observe({ type: 'longtask', buffered: true });
  const paragraph = (text) => [...document.querySelectorAll('[data-transcript-content] p')].findLast((p) => p.textContent.includes(text));
  const inView = (el) => {
    // ScrollArea's scroller: the transcript's own, not a wide block's inside it.
    const view = el.closest('[data-transcript-content]').closest('.overflow-auto')?.getBoundingClientRect();
    const at = el.getBoundingClientRect();
    return !!view && at.height > 0 && at.bottom > view.top && at.top < view.bottom && el.checkVisibility({ opacityProperty: true, visibilityProperty: true });
  };
  // After the frame's paint: a task posted from its animation frame.
  const painted = (run) => {
    const { port1, port2 } = new MessageChannel();
    port1.onmessage = () => run(performance.now());
    port2.postMessage(null);
  };
  let newestEl = null;
  const frame = () => {
    if (!newestEl?.isConnected) newestEl = paragraph(newest) ?? null;
    if (newestEl && (probe.newestAt !== null || inView(newestEl))) {
      if (probe.newestAt === null) {
        probe.newestAt = 0;
        painted((now) => { probe.newestAt = now; });
      }
      probe.tops.push(newestEl.getBoundingClientRect().top);
      if (probe.filledAt === null && paragraph(oldest)) {
        probe.filledAt = 0;
        painted((now) => { probe.filledAt = now; });
      }
    }
    requestAnimationFrame(frame);
  };
  requestAnimationFrame(frame);
}

test.use({ headless: !process.env.PERF_HEADED, viewport: { width: 1280, height: 900 } });

test.describe('opening a thread', () => {
  test.skip(!process.env.PERF, 'set PERF=1 to run the thread-open benchmark');
  test.setTimeout(120_000);

  test('newest reply first, older turns behind it', async ({ page }, testInfo) => {
    await mockAPI(page, chatViewOverrides({
      threadStatus: { can_reconnect: false, status: 'completed', latest_turn_index: TURNS - 1 },
    }));
    const asked = [];
    await page.route(`**/api/v1/threads/${TH}/messages/replay*`, async (route) => {
      const params = new URL(route.request().url()).searchParams;
      const body = replayPage(params);
      asked.push({ limit: params.get('limit'), beforeTurn: params.get('before_turn'), bytes: body.length });
      await route.fulfill({
        status: 200,
        headers: { 'Content-Type': 'text/event-stream', 'Access-Control-Allow-Origin': '*' },
        body,
      });
    });
    await page.addInitScript(installOpenProbe, { newest: marker(TURNS - 1), oldest: marker(TURNS - FILLED_TURNS) });
    const client = await page.context().newCDPSession(page);
    await client.send('Emulation.setCPUThrottlingRate', { rate: CPU_RATE });

    await page.goto(`/chat/t/${TH}`);
    await page.waitForFunction(() => window.__open.filledAt > 0, null, { timeout: 90_000 });
    // Late growth (fonts, highlighting) would still move the reply.
    await page.waitForTimeout(1000);

    const seen = await page.evaluate(() => {
      const replay = performance.getEntriesByType('resource').find((e) => e.name.includes('/messages/replay'));
      const { newestAt, filledAt, tops, longTasks } = window.__open;
      return { lastByte: replay.responseEnd, newestAt, filledAt, tops, longTasks };
    });
    const after = seen.longTasks.filter((t) => t.start >= seen.newestAt);
    const metrics = {
      newestVisibleMs: Math.round(seen.newestAt - seen.lastByte),
      filledMs: Math.round(seen.filledAt - seen.lastByte),
      longestTaskAfterVisibleMs: Math.round(Math.max(0, ...after.map((t) => t.ms))),
      newestReplyMovedPx: Math.round(Math.max(...seen.tops) - Math.min(...seen.tops)),
    };
    const config = { cpu: CPU_RATE, turns: TURNS, sections: SECTIONS };
    console.log(JSON.stringify({ label: label(), config, metrics, asked }));
    writeRun('thread-open', { label: label(), config, metrics, asked }, testInfo);
    expect(metrics.newestVisibleMs).toBeGreaterThan(0);
  });
});
