/**
 * The main transcript on a send: the reader's message is pinned near the
 * viewport top and the reply fills the room under it, which a floor under the
 * transcript (`data-transcript-floor`) holds open, so nothing scrolls while it
 * fits. A reply that outgrows the view leaves it where it is and offers the
 * jump. A reader who takes it, or who asked to be carried, is followed by a
 * glide, one write per frame, which these cases intercept at the moment a
 * test can stage but a reader only meets by chance: between a glide's write
 * and its scroll event, which arrives a frame later.
 */
import { configureSSE, releaseSSE, resetMockServer, mockAPI, test, expect } from './fixtures.js';
import { sseEvents } from './helpers/mockResponses.js';
import { TH, WS, chatViewOverrides, openThread, replayNothing, send } from './helpers/chatScenario.js';
import { sampleFrames, stopSampling } from './helpers/frameProbe.js';
import { buildEvents } from './perf/streamFixture.js';

// ANCHOR_OFFSET_PX in utils/scrollDom.ts: the gap left above a pinned message.
const PIN_GAP = 16;
// AT_BOTTOM_PX in utils/scrollHelpers.ts: as close to the end as counts as at it.
const AT_END = 4;
// NEAR_BOTTOM_PX in utils/scrollHelpers.ts: a glide trailing the end is within it.
const NEAR_END = 120;
const QUESTION = 'And what changed in the second quarter?';
const PARA = 'Margins held through the quarter while revenue grew on the new segment and guidance stayed where it was. ';

/** A reply of `n` three-sentence paragraphs, one chunk each. */
const paragraphs = (n) => Array.from({ length: n }, () => sseEvents.messageChunk(`${PARA.repeat(3)}\n\n`));

/** Two settled turns, so the thread opens with history above the composer. */
function historyReplay() {
  const ts = new Date(Date.now() - 600_000).toISOString();
  const out = [];
  for (let i = 0; i < 2; i++) {
    out.push({ event: 'user_message', data: { thread_id: TH, turn_index: i, content: `Question ${i + 1} about the quarter?`, timestamp: ts, metadata: { msg_type: 'agent', workspace_id: WS } } });
    const md = `Answer ${i + 1}. ` + 'Revenue rose on data-center demand while gross margin eased on early yields. '.repeat(14);
    out.push({ event: 'message_chunk', data: { thread_id: TH, agent: 'model:hist', id: `lc_run--hist${i}`, role: 'assistant', content: md, content_type: 'text', turn_index: i } });
    out.push({ event: 'message_chunk', data: { thread_id: TH, agent: 'model:hist', id: `lc_run--hist${i}`, role: 'assistant', content: '', content_type: 'text', finish_reason: 'stop', turn_index: i } });
  }
  out.push(sseEvents.replayDone());
  return out;
}

/** A short reply to turn 2: a few lines, streamed over about a second and a half. */
function shortReply() {
  const text = 'Mostly yields, not mix. The data-center share rose while margin fell, and a richer mix should have lifted it.';
  const events = [{ ...sseEvents.messageChunk('', 'text', 2), delayAfter: 300 }];
  for (const piece of text.match(/\s*\S+/g)) events.push({ ...sseEvents.messageChunk(piece, 'text', 2), delayAfter: 60 });
  events.push(sseEvents.finishStop(2), sseEvents.creditUsage());
  return events;
}

function viewport(page) {
  return page.locator('main [data-transcript-content]').locator('xpath=ancestor::div[contains(@class, "overflow-auto")][1]');
}

function view(page) {
  return page.evaluate(() => {
    const vp = document.querySelector('main [data-transcript-content]').closest('.overflow-auto');
    const floor = vp.querySelector('[data-transcript-floor]');
    const users = vp.querySelectorAll('[data-message-role="user"]');
    const user = users[users.length - 1];
    return {
      top: vp.scrollTop,
      fromBottom: vp.scrollHeight - vp.scrollTop - vp.clientHeight,
      floor: floor.style.minHeight,
      userTop: user ? user.getBoundingClientRect().top - vp.getBoundingClientRect().top : null,
    };
  });
}

const streaming = (page) => page.locator('button[aria-label="Stop"]');

test.describe('pin on send', () => {
  test.beforeEach(async ({ page }) => {
    await resetMockServer();
    await mockAPI(page, chatViewOverrides());
    await configureSSE({ method: 'GET', path: `/api/v1/threads/${TH}/messages/replay`, events: historyReplay(), delay: 10 });
    await configureSSE({ method: 'POST', path: `/api/v1/threads/${TH}/messages`, events: shortReply(), delay: 10 });
    await page.setViewportSize({ width: 1280, height: 720 });
    await page.goto(`/chat/t/${TH}`);
    await page.waitForSelector('textarea', { timeout: 10000 });
    await page.waitForSelector('[data-message-role="assistant"]', { timeout: 10000 });
    // The history draws in a fallback until its web font arrives over the
    // network, and the swap rewraps it: under a pinned message that moves the
    // view's offset for a reason that is not the turn's.
    await page.evaluate(() => document.fonts.ready.then(() => true));
  });

  test("pins the reader's message under the top, and a short reply streams in under it without scrolling", async ({ page }) => {
    // A settled thread opens at its end, with nothing held open under it. Not
    // to the pixel: scroll anchoring can take a pixel or two back as the
    // history's rows settle, which still reads as the end.
    await expect.poll(async () => (await view(page)).fromBottom).toBeLessThanOrEqual(AT_END);
    expect((await view(page)).floor).toBe('');

    await page.locator('textarea').fill(QUESTION);
    await page.keyboard.press('Enter');
    await expect(page.getByText(QUESTION)).toBeVisible();
    await expect.poll(async () => (await view(page)).userTop, { timeout: 3000 }).toBeCloseTo(PIN_GAP, 0);
    const pinned = await view(page);
    expect(pinned.floor).not.toBe('');

    // Sampled every frame until the turn ends: the reply fills the room under
    // the message, and the view never moves.
    await sampleFrames(page, () => ({
      top: document.querySelector('main [data-transcript-content]').closest('.overflow-auto').scrollTop,
      live: !!document.querySelector('button[aria-label="Stop"]'),
    }));
    await expect(streaming(page)).toBeHidden({ timeout: 15000 });
    const samples = await stopSampling(page);
    const ended = samples.findIndex((s) => !s.live);
    const tops = samples.slice(0, ended < 0 ? samples.length : ended + 1).map((s) => s.top);
    // The streaming indicator leaves and the reply's actions land.
    await page.waitForTimeout(1200);
    // Enough frames to have seen a move; a loaded runner draws few of them.
    expect(tops.length).toBeGreaterThan(5);
    expect(Math.max(...tops) - Math.min(...tops)).toBeLessThan(1);
    const after = await view(page);
    expect(Math.abs(after.top - pinned.top)).toBeLessThan(1);
    expect(after.userTop).toBeCloseTo(PIN_GAP, 0);
  });

  // The browser clamps a reader at the end to a taller view before the floor
  // is measured for it, which leaves blank room under them for the moment:
  // the pin is put back, and nothing has outgrown the view to offer a jump to.
  test('keeps the pinned message through a taller window and back around a reply that fits', async ({ page }) => {
    await page.locator('textarea').fill(QUESTION);
    await page.keyboard.press('Enter');
    await expect.poll(async () => (await view(page)).userTop, { timeout: 3000 }).toBeCloseTo(PIN_GAP, 0);
    await expect(streaming(page)).toBeHidden({ timeout: 15000 });
    await page.waitForTimeout(1200);
    const pill = page.locator('.jump-to-latest-pill');
    for (const height of [820, 720]) {
      await page.setViewportSize({ width: 1280, height });
      await page.waitForTimeout(500);
      const now = await view(page);
      expect(Math.abs(now.userTop - PIN_GAP)).toBeLessThanOrEqual(1);
      expect(now.fromBottom).toBeLessThanOrEqual(AT_END);
      await expect(pill).toHaveAttribute('data-state', 'closed');
    }
  });

  // A narrower window rewraps the history above the pinned message, which
  // moves the pin and the floor's end with it before the view moves: the
  // blank room that opens under the view is the floor's, not the reply
  // outgrowing it, so the message is put back on the pin, not let go.
  test('keeps the pinned message on its pin while the history above rewraps', async ({ page }) => {
    await page.locator('textarea').fill(QUESTION);
    await page.keyboard.press('Enter');
    await expect.poll(async () => (await view(page)).userTop, { timeout: 3000 }).toBeCloseTo(PIN_GAP, 0);
    await expect(streaming(page)).toBeHidden({ timeout: 15000 });
    await page.waitForTimeout(1200);
    const pill = page.locator('.jump-to-latest-pill');
    for (const width of [1100, 900, 1280]) {
      await page.setViewportSize({ width, height: 720 });
      await page.waitForTimeout(500);
      const now = await view(page);
      expect(Math.abs(now.userTop - PIN_GAP)).toBeLessThanOrEqual(1);
      await expect(pill).toHaveAttribute('data-state', 'closed');
    }
  });

  test('gives the room back as the reader scrolls up out of it, without moving them', async ({ page }) => {
    await page.locator('textarea').fill(QUESTION);
    await page.keyboard.press('Enter');
    await expect.poll(async () => (await view(page)).userTop, { timeout: 3000 }).toBeCloseTo(PIN_GAP, 0);
    await expect(streaming(page)).toBeHidden({ timeout: 15000 });
    await page.waitForTimeout(800);

    const box = await viewport(page).boundingBox();
    await page.mouse.move(box.x + box.width / 2, box.y + 200);
    let prev = await view(page);
    for (let i = 0; i < 4; i++) {
      await page.mouse.wheel(0, -150);
      await page.waitForTimeout(400);
      const now = await view(page);
      // Each notch moves the view by the notch and no more: the floor leaving
      // never clamps it.
      expect(prev.top - now.top).toBeGreaterThan(140);
      expect(prev.top - now.top).toBeLessThan(160);
      prev = now;
    }
    expect(prev.floor).toBe('');
  });

  // One live mark at a time: the jump carries the turn's only while the
  // turn's own is out of sight.
  test('marks the jump as running only once the end of the turn is out of view', async ({ page }) => {
    const opening = 'Mostly yields, not mix.';
    await configureSSE({
      method: 'POST',
      path: `/api/v1/threads/${TH}/messages`,
      events: [
        sseEvents.messageChunk(opening, 'text', 2),
        { ...sseEvents.messageChunk(' A richer mix should have lifted it.', 'text', 2), holdUntil: 'held' },
        sseEvents.finishStop(2),
        sseEvents.creditUsage(),
      ],
      delay: 10,
    });
    await page.locator('textarea').fill(QUESTION);
    await page.keyboard.press('Enter');
    await expect.poll(async () => (await view(page)).userTop, { timeout: 3000 }).toBeCloseTo(PIN_GAP, 0);
    await expect(page.getByText(opening)).toBeVisible();
    const pill = page.locator('.jump-to-latest-pill');
    const mark = pill.locator('.breathing-dot');
    const ownMark = page.getByTestId('streaming-indicator');

    const box = await viewport(page).boundingBox();
    await page.mouse.move(box.x + box.width / 2, box.y + 200);
    await page.mouse.wheel(0, -200);
    await expect(pill).toHaveAttribute('data-state', 'open');
    await expect(ownMark).toBeInViewport();
    await expect(mark).toHaveCount(0);

    await page.mouse.wheel(0, -600);
    await expect(ownMark).not.toBeInViewport();
    await expect(mark).toHaveCount(1);
    await expect(pill).toHaveAccessibleName(/still arriving/);

    await releaseSSE('held');
    await expect(streaming(page)).toBeHidden({ timeout: 15000 });
    await expect(mark).toHaveCount(0);
  });

  test('pins at once for a reader who prefers reduced motion', async ({ page }) => {
    await page.emulateMedia({ reducedMotion: 'reduce' });
    await page.locator('textarea').fill(QUESTION);
    await page.keyboard.press('Enter');
    await page.waitForFunction((q) => [...document.querySelectorAll('[data-message-role="user"]')].some((el) => el.textContent.includes(q)), QUESTION);
    // The frame after the message renders already shows it pinned.
    const top = await page.evaluate(() => new Promise((resolve) => requestAnimationFrame(() => {
      const vp = document.querySelector('main [data-transcript-content]').closest('.overflow-auto');
      const users = vp.querySelectorAll('[data-message-role="user"]');
      resolve(users[users.length - 1].getBoundingClientRect().top - vp.getBoundingClientRect().top);
    })));
    expect(top).toBeCloseTo(PIN_GAP, 0);
  });
});

/**
 * Runs `onFollow` once, after the first glide write that moves the view down at
 * least `minMove` px: in a microtask, once the frame that wrote has returned and
 * before the write's scroll event, as a reader's input would land.
 */
async function interceptFollow(page, minMove, onFollow) {
  await page.evaluate(([minMove, body]) => {
    const vp = document.querySelector('main [data-transcript-content]').closest('.overflow-auto');
    const scrollTo = vp.scrollTo;
    const act = new Function('vp', 'top', body);
    window.__intercepted = false;
    vp.scrollTo = function (arg) {
      const before = this.scrollTop;
      scrollTo.apply(this, arguments);
      // Every scroll the transcript makes is a bare position inside the range,
      // and once the reply has outgrown the room under the message only the
      // glide is writing, a frame at a time.
      const glide = typeof arg === 'object' && typeof arg.top === 'number' && !arg.behavior && arg.top < this.scrollHeight - this.clientHeight + 1;
      if (window.__intercepted || !glide || this.scrollTop - before < minMove) return;
      window.__intercepted = true;
      const top = this.scrollTop;
      queueMicrotask(() => act(this, top));
    };
  }, [minMove, onFollow]);
  await page.waitForFunction(() => window.__intercepted, null, { timeout: 8000 });
}

// A reader who asked to be carried ("Follow" in Settings).
test.describe('streaming follow', () => {
  test.beforeEach(async ({ page }) => {
    await resetMockServer();
    await openThread(page, { replyScroll: 'follow' });
    await configureSSE({ method: 'POST', path: `/api/v1/threads/${TH}/messages`, events: buildEvents(8, { sections: 12 }), delay: 20 });
    await page.setViewportSize({ width: 1280, height: 720 });
    await send(page, 'Give me an earnings deep dive on NVDA');
    // The reply is well past the room under the message, and the glide
    // carries its end.
    await page.waitForFunction(() => {
      const vp = document.querySelector('main [data-transcript-content]')?.closest('.overflow-auto');
      return vp && vp.scrollTop > 400 && document.querySelector('button[aria-label="Stop"]');
    }, null, { timeout: 20000 });
  });

  test('keeps following when a tall block lands before the glide is seen', async ({ page }) => {
    // The glide's scroll event then finds the bottom 600 px away, further than
    // the band, though the reader never moved.
    await interceptFollow(page, 0, `
      const block = document.createElement('div');
      block.style.height = '600px';
      vp.querySelector('.max-w-3xl').appendChild(block);
    `);
    await expect.poll(async () => (await view(page)).fromBottom).toBeLessThan(5);
    await expect(page.getByRole('button', { name: 'Scroll to latest message' })).toBeHidden();
  });

  test('keeps following when content above the view closes while the glide trails the end', async ({ page }) => {
    // The browser's scroll anchoring moves the view up by what closed, which
    // left from the end more than AT_END away reads as a reader's scroll up.
    const shrunk = await page.evaluate((atEnd) => new Promise((resolve) => {
      const vp = document.querySelector('main [data-transcript-content]').closest('.overflow-auto');
      const user = vp.querySelector('[data-message-role="user"]');
      const tick = () => {
        if (vp.scrollHeight - vp.scrollTop - vp.clientHeight <= atEnd * 2) {
          requestAnimationFrame(tick);
          return;
        }
        const top = vp.scrollTop;
        user.style.marginTop = '-120px';
        requestAnimationFrame(() => resolve(top - vp.scrollTop));
      };
      requestAnimationFrame(tick);
    }), AT_END);
    expect(shrunk).toBeGreaterThan(60);
    await page.waitForTimeout(1000);
    await expect(streaming(page)).toBeVisible();
    expect((await view(page)).fromBottom).toBeLessThan(160);
    await expect(page.getByRole('button', { name: 'Scroll to latest message' })).toBeHidden();
  });

  test('lets a reader leave by a notch taken before the glide is seen', async ({ page }) => {
    // Measured from where the view was before the write, the notch would read
    // as a move down.
    // A notch comes with its wheel event, as the reader's input would.
    await interceptFollow(page, 1, `
      vp.dispatchEvent(new WheelEvent('wheel', { deltaY: -12, bubbles: true }));
      vp.scrollTop = top - 12;
      window.__nudgedTop = vp.scrollTop;
    `);
    await page.waitForTimeout(1000);
    const nudged = await page.evaluate(() => window.__nudgedTop);
    const after = await view(page);
    expect(Math.abs(after.top - nudged)).toBeLessThan(2);
    expect(after.fromBottom).toBeGreaterThan(12);
    await expect(page.getByRole('button', { name: 'Scroll to latest message' })).toBeVisible();
  });

  test('stays with the end of a fast reply', async ({ page }) => {
    // Sampled every frame for three seconds of streaming: the gap to the end
    // stays within a few lines, never a screen behind.
    await sampleFrames(page, () => {
      const vp = document.querySelector('main [data-transcript-content]').closest('.overflow-auto');
      return { gap: vp.scrollHeight - vp.scrollTop - vp.clientHeight };
    });
    await page.waitForTimeout(3000);
    const gaps = (await stopSampling(page)).map((s) => s.gap);
    expect(gaps.length).toBeGreaterThan(60);
    expect(Math.max(...gaps)).toBeLessThan(160);
    await expect(streaming(page)).toBeVisible();
    await expect(page.getByRole('button', { name: 'Scroll to latest message' })).toBeHidden();
  });
});

/** A Task the main agent spawns, then, once the test has had time to open its
 *  card, a subagent reply streamed fast and long enough to outgrow the view. */
function subagentTurn() {
  const taskChunk = (content) => {
    const event = sseEvents.messageChunk(content, 'text');
    return { ...event, data: { ...event.data, agent: 'task:follow-check' } };
  };
  const events = [
    sseEvents.toolCalls([{ name: 'Task', args: { description: 'Review the filings', prompt: 'Review the filings' }, id: 'toolu_task' }]),
    sseEvents.finishToolCalls(),
    { event: 'artifact', data: { thread_id: TH, artifact_type: 'task', tool_call_id: 'toolu_task', payload: { task_id: 'follow-check', action: 'spawned', description: 'Review the filings', type: 'research' } } },
    { ...sseEvents.messageChunk('Review underway.'), delayAfter: 2500 },
  ];
  for (let i = 0; i < 40; i++) {
    const words = `Finding ${i + 1}: the filings point the same way on margin, mix and the data-center share. `.match(/\S+\s*/g);
    words.forEach((w, j) => events.push({ ...taskChunk(j === words.length - 1 ? `${w}\n\n` : w), delayAfter: 12 }));
  }
  events.push(sseEvents.messageChunk('Review complete.'), sseEvents.finishStop());
  return events;
}

/** Two Tasks the main agent spawns, each writing a transcript longer than the view. */
function twoSubagentsTurn() {
  const tasks = [['filings', 'Review the filings', 'Finding'], ['guidance', 'Check the guidance', 'Guide note']];
  const events = [];
  for (const [id, description] of tasks) {
    events.push(
      sseEvents.toolCalls([{ name: 'Task', args: { description, prompt: description }, id: `toolu_${id}` }]),
      sseEvents.finishToolCalls(),
      { event: 'artifact', data: { thread_id: TH, artifact_type: 'task', tool_call_id: `toolu_${id}`, payload: { task_id: id, action: 'spawned', description, type: 'research' } } },
    );
  }
  for (const [id, , line] of tasks) {
    for (let i = 0; i < 40; i++) {
      const event = sseEvents.messageChunk(`${line} ${i + 1}: the filings point the same way on margin, mix and the data-center share.\n\n`, 'text');
      events.push({ ...event, data: { ...event.data, agent: `task:${id}` } });
    }
  }
  events.push(sseEvents.messageChunk('Both underway.'), sseEvents.finishStop());
  return events;
}

/** The open subagent transcript's scroller, found by its text. */
const SUBAGENT_SCROLLER = `[...document.querySelectorAll('.overflow-auto')].find((el) => el.clientHeight > 0 && el.textContent.includes('Finding 1:'))`;

test.describe('a count opened at the end of a live turn', () => {
  // Opening a row holds it where the reader clicked and lets what it opened
  // grow downward, so the end can leave the view with no scroll of theirs.
  // The reply then ran on under the composer with nothing to bring them back.
  test('offers the jump once the end is out of view, takes it away when the count shuts, and follows the reply from it', async ({ page }) => {
    await resetMockServer();
    await openThread(page, { replyScroll: 'follow' });
    await page.setViewportSize({ width: 1280, height: 720 });
    const events = paragraphs(14);
    for (let i = 0; i < 6; i++) {
      events.push(sseEvents.toolCalls([{ name: 'Grep', args: { pattern: `term${i}`, path: 'data' }, id: `g${i}` }]));
      events.push({ ...sseEvents.finishToolCalls(), delayAfter: 120 });
      events.push({ ...sseEvents.toolCallResult(`g${i}`, 'data/a.csv:1'), delayAfter: 80 });
    }
    events.push(sseEvents.toolCalls([{ name: 'WebFetch', args: { url: 'https://one.example.com' }, id: 'w1' }]));
    events.push(sseEvents.finishToolCalls());
    // In flight until the count is open.
    events.push({ ...sseEvents.toolCallResult('w1', 'Fetched'), holdUntil: 'opened' });
    for (let i = 0; i < 6; i++) events.push({ ...sseEvents.messageChunk(`${PARA.repeat(3)}\n\n`), delayAfter: 300 });
    // More of the reply once the reader has come back to it.
    for (let i = 0; i < 4; i++) events.push({ ...sseEvents.messageChunk(`${PARA.repeat(3)}\n\n`), delayAfter: 300, ...(i === 0 ? { holdUntil: 'rejoined' } : {}) });
    events.push({ ...sseEvents.finishStop(), holdUntil: 'followed' }, sseEvents.creditUsage());
    await configureSSE({ method: 'POST', path: `/api/v1/threads/${TH}/messages`, events, delay: 20 });
    await send(page, 'Check margins');
    const zone = page.locator('[data-testid="activity-live-zone"]');
    await expect(zone).toContainText('one.example.com', { timeout: 20000 });
    await expect.poll(() => zone.locator(':scope > *').count(), { timeout: 10000 }).toBe(1);
    const below = () => page.evaluate(() => {
      const vp = document.querySelector('main [data-transcript-content]').closest('.overflow-auto');
      return vp.scrollHeight - vp.scrollTop - vp.clientHeight;
    });
    const pill = page.locator('.jump-to-latest-pill');
    await expect.poll(below).toBeLessThanOrEqual(AT_END);
    await expect(pill).toHaveAttribute('data-state', 'closed');

    const count = page.locator('[id^="activity-summary-"]').last();
    await count.click();
    // The six steps opened under the count, past the end of the view. Nothing
    // grows again, and the hold on the count still ends with the pill up.
    await expect.poll(below).toBeGreaterThan(150);
    await expect(pill).toHaveAttribute('data-state', 'open');
    // Shut again, the reader is back at the end.
    await count.click();
    await expect.poll(below).toBeLessThanOrEqual(AT_END);
    await expect(pill).toHaveAttribute('data-state', 'closed');

    // Open once more, and the reply runs on below the steps.
    await count.click();
    await expect.poll(below).toBeGreaterThan(150);
    await releaseSSE('opened');
    await expect.poll(below, { timeout: 15000 }).toBeGreaterThan(400);
    await expect(pill).toHaveAttribute('data-state', 'open');

    // The pill takes them to the end, and they ride it from there.
    await pill.click();
    await expect.poll(below).toBeLessThanOrEqual(AT_END);
    await expect(pill).toHaveAttribute('data-state', 'closed');
    const height = () => page.evaluate(() => document.querySelector('main [data-transcript-content]').closest('.overflow-auto').scrollHeight);
    const before = await height();
    await releaseSSE('rejoined');
    await expect.poll(async () => (await height()) - before, { timeout: 15000 }).toBeGreaterThan(300);
    await expect.poll(below).toBeLessThanOrEqual(NEAR_END);
    await expect(pill).toHaveAttribute('data-state', 'closed');
    await releaseSSE('followed');
  });

  // The hold on a toggled row ends on its own clock and decides the pill by
  // where the view is then. A jump taken inside that second was still gliding
  // when the clock ran out, so it was read as a reader away from the end: the
  // pill came back over a view at the end, and the reply was not followed.
  test('leaves a jump taken while the toggled row is still held to land', async ({ page }) => {
    await resetMockServer();
    await openThread(page, { replyScroll: 'follow' });
    await page.setViewportSize({ width: 1280, height: 720 });
    const events = paragraphs(14);
    for (let i = 0; i < 6; i++) {
      events.push(sseEvents.toolCalls([{ name: 'Grep', args: { pattern: `term${i}`, path: 'data' }, id: `g${i}` }]));
      events.push({ ...sseEvents.finishToolCalls(), delayAfter: 120 });
      events.push({ ...sseEvents.toolCallResult(`g${i}`, 'data/a.csv:1'), delayAfter: 80 });
    }
    events.push(sseEvents.toolCalls([{ name: 'WebFetch', args: { url: 'https://one.example.com' }, id: 'w1' }]));
    events.push(sseEvents.finishToolCalls());
    events.push({ ...sseEvents.toolCallResult('w1', 'Fetched'), holdUntil: 'opened' });
    for (let i = 0; i < 6; i++) events.push(sseEvents.messageChunk(`Later ${i}. ${PARA.repeat(3)}\n\n`));
    events.push({ ...sseEvents.finishStop(), holdUntil: 'landed' }, sseEvents.creditUsage());
    await configureSSE({ method: 'POST', path: `/api/v1/threads/${TH}/messages`, events, delay: 20 });
    await send(page, 'Check margins');
    const zone = page.locator('[data-testid="activity-live-zone"]');
    await expect(zone).toContainText('one.example.com', { timeout: 20000 });
    const below = () => page.evaluate(() => {
      const vp = document.querySelector('main [data-transcript-content]').closest('.overflow-auto');
      return vp.scrollHeight - vp.scrollTop - vp.clientHeight;
    });
    const pill = page.locator('.jump-to-latest-pill');
    const count = page.locator('[id^="activity-summary-"]').last();
    await expect.poll(below).toBeLessThanOrEqual(AT_END);

    // Away from the end, with the steps open and the reply all in below them.
    await count.click();
    await expect(pill).toHaveAttribute('data-state', 'open');
    await releaseSSE('opened');
    await expect(page.locator('main [data-transcript-content]')).toContainText('Later 5.', { timeout: 15000 });
    await expect.poll(below).toBeGreaterThan(400);

    // The count shut holds its row for a second, and the jump is taken in it:
    // the glide is still under way when that second is up.
    await count.click();
    await page.waitForTimeout(800);
    await pill.click();
    await expect.poll(below).toBeLessThanOrEqual(AT_END);
    await page.waitForTimeout(600);
    expect(await below()).toBeLessThanOrEqual(AT_END);
    await expect(pill).toHaveAttribute('data-state', 'closed');
    await releaseSSE('landed');
  });
});

test.describe('a width change short of the end', () => {
  // A rewrap holds the row at the top of the view as a toggle holds its row,
  // but the reader has chosen nothing: the pill is not theirs to be handed.
  test('leaves the pill down for a reader the window resized', async ({ page }) => {
    await resetMockServer();
    await mockAPI(page, chatViewOverrides());
    await configureSSE({ method: 'GET', path: `/api/v1/threads/${TH}/messages/replay`, events: historyReplay(), delay: 10 });
    await page.setViewportSize({ width: 1280, height: 720 });
    await page.goto(`/chat/t/${TH}`);
    await page.waitForSelector('[data-message-role="assistant"]', { timeout: 10000 });
    await page.evaluate(() => document.fonts.ready.then(() => true));
    await expect.poll(async () => (await view(page)).fromBottom).toBeLessThanOrEqual(AT_END);
    const pill = page.locator('.jump-to-latest-pill');

    // Up and most of the way back: short of the end, and inside the band a
    // reader coming down is following from.
    await viewport(page).hover();
    await page.mouse.wheel(0, -300);
    await expect(pill).toHaveAttribute('data-state', 'open');
    await page.mouse.wheel(0, 240);
    await expect(pill).toHaveAttribute('data-state', 'closed');
    const short = (await view(page)).fromBottom;
    expect(short).toBeGreaterThan(AT_END);
    expect(short).toBeLessThan(NEAR_END);

    await page.setViewportSize({ width: 1100, height: 720 });
    // Past the second the rewrap holds its row for.
    await page.waitForTimeout(1500);
    await expect(pill).toHaveAttribute('data-state', 'closed');
  });
});

test.describe('subagent follow', () => {
  test('sends an instruction and Send now to the panel task while the main draft stays put', async ({ page }) => {
    await resetMockServer();
    const task = `/threads/${TH}/tasks/follow-check`;
    let instruction;
    let sentNow;
    await mockAPI(page, {
      ...chatViewOverrides(),
      [`GET ${task}/status`]: { status: 'active' },
      [`POST ${task}/messages`]: (route) => {
        instruction = route.request().postDataJSON();
        return route.fulfill({ json: {} });
      },
      [`POST ${task}/messages/*/send-now`]: (route) => {
        sentNow = new URL(route.request().url()).pathname;
        return route.fulfill({ json: { sent_now: true } });
      },
    });
    await replayNothing();
    const events = subagentTurn().slice(0, 4);
    events.push({ ...sseEvents.finishStop(), holdUntil: 'instructed' });
    await configureSSE({ method: 'POST', path: `/api/v1/threads/${TH}/messages`, events, delay: 10 });
    await send(page, 'Review the filings');
    await expect(page.getByText('Review underway.', { exact: true })).toBeVisible();
    await page.locator('textarea').fill('Draft for main');
    await page.getByRole('button', { name: 'Open subagent: Review the filings' }).click();
    const panel = page.locator('[data-panel-chat="task:follow-check"]');
    await panel.getByRole('button', { name: 'Instruct' }).click();
    await panel.getByRole('textbox').fill('Focus on margins');
    await panel.getByRole('textbox').press('Enter');
    await panel.getByTestId('send-now').click();
    expect(instruction).toMatchObject({ content: 'Focus on margins', input_id: expect.any(String) });
    await expect.poll(() => sentNow).toBe(`/api/v1${task}/messages/${instruction.input_id}/send-now`);
    await expect(page.locator('textarea')).toHaveValue('Draft for main');
    await releaseSSE('instructed');
  });

  test('glides after the end of a subagent reply streaming in its own view', async ({ page }) => {
    await resetMockServer();
    await openThread(page);
    await configureSSE({ method: 'POST', path: `/api/v1/threads/${TH}/messages`, events: subagentTurn(), delay: 5 });
    await page.setViewportSize({ width: 1280, height: 720 });
    await send(page, 'Review the filings');
    await expect(page.getByText('Review underway.', { exact: true })).toBeVisible();
    await page.getByRole('button', { name: /Review the filings/ }).first().click();

    // Sampled every frame from the reply's first line until it outgrows the
    // view and runs a while past it: the gap to the end stays within a few
    // lines, and the view moves a little each frame rather than a line at once.
    await sampleFrames(page, (find) => {
      const vp = (window.__subagentScroller ??= new Function(`return ${find}`)());
      return vp ? { gap: vp.scrollHeight - vp.scrollTop - vp.clientHeight, top: vp.scrollTop, overflow: vp.scrollHeight - vp.clientHeight, frame: document.timeline.currentTime } : {};
    }, SUBAGENT_SCROLLER);
    await page.waitForFunction(() => window.__subagentScroller);
    await page.waitForTimeout(7000);
    const run = (await stopSampling(page)).filter((s) => s.top !== undefined);
    const steps = run.slice(1).map((s, i) => s.top - run[i].top).filter((step) => step !== 0);
    // The sampler's frame runs before the glide's, so each step it reads was
    // drawn over the frame before, timed on the frames' own clock as the glide
    // times its motion.
    const speeds = run.slice(2).map((s, i) => Math.abs(s.top - run[i + 1].top) / (run[i + 1].frame - run[i].frame));
    expect(run[run.length - 1].overflow).toBeGreaterThan(300);
    expect(steps.length).toBeGreaterThan(30);
    expect(Math.max(...run.map((s) => s.gap))).toBeLessThan(160);
    // A few px a frame at this pace, under 12 px a 60 Hz frame: on a runner
    // short of CPU frames drop, and a frame that spans two moves as far as two.
    // A smooth scroll restarted on each message steps 18 px a frame over and
    // over.
    expect(Math.max(...speeds)).toBeLessThan(12 / (1000 / 60));
    // The reply's end: the view lands on it.
    await expect.poll(() => page.evaluate((find) => {
      const vp = new Function(`return ${find}`)();
      return vp.scrollHeight - vp.scrollTop - vp.clientHeight;
    }, SUBAGENT_SCROLLER), { timeout: 15000 }).toBeLessThanOrEqual(AT_END);
  });

  // The subagent pane once took over the main transcript's elements, with the
  // floor a pinned send holds open below its message. Sent under a long turn,
  // that floor ran thousands of px past the subagent's transcript, and the
  // pane opened at its bottom: blank above the status bar until a reload.
  test('opens on its own transcript after a send pinned under a long turn', async ({ page }) => {
    await resetMockServer();
    await openThread(page);
    await page.setViewportSize({ width: 1280, height: 720 });
    await configureSSE({ method: 'POST', path: `/api/v1/threads/${TH}/messages`, events: [...paragraphs(30), sseEvents.finishStop()], delay: 5 });
    await send(page, 'How did the quarter go?');
    await expect(page.getByRole('button', { name: 'Send message', exact: true })).toBeVisible({ timeout: 15000 });

    await configureSSE({ method: 'POST', path: `/api/v1/threads/${TH}/messages`, events: subagentTurn(), delay: 5 });
    await page.locator('textarea').fill('Review the filings');
    await page.getByRole('button', { name: 'Send message', exact: true }).click();
    await expect(page.getByText('Review underway.', { exact: true })).toBeVisible();
    await page.getByRole('button', { name: /Review the filings/ }).first().click();

    // Before the subagent writes anything, its prompt is the whole transcript.
    await expect(page.getByText('From main agent')).toBeInViewport();
    // And once it has, the follow rides its end, not the end of a leftover floor.
    await expect(page.getByText('Finding 40:', { exact: false })).toBeInViewport({ timeout: 15000 });
  });

  // Opening the panel reflows the main transcript. Closing it should return
  // the reader to the same place, even mid-way through a long turn.
  test('keeps the main transcript in place through a subagent panel visit', async ({ page }) => {
    await resetMockServer();
    await openThread(page);
    await page.setViewportSize({ width: 1280, height: 720 });
    await configureSSE({ method: 'POST', path: `/api/v1/threads/${TH}/messages`, events: [...paragraphs(30), sseEvents.finishStop()], delay: 5 });
    await send(page, 'How did the quarter go?');
    await expect(page.getByRole('button', { name: 'Send message', exact: true })).toBeVisible({ timeout: 15000 });
    const events = subagentTurn().slice(0, 4);
    events.push({ ...sseEvents.finishStop(), holdUntil: 'panel-closed' });
    await configureSSE({ method: 'POST', path: `/api/v1/threads/${TH}/messages`, events, delay: 5 });
    await page.locator('textarea').fill('Review the filings');
    await page.getByRole('button', { name: 'Send message', exact: true }).click();
    await expect(page.getByText('Review underway.', { exact: true })).toBeVisible();

    // Up in the long turn, far from both ends.
    const left = await viewport(page).evaluate((vp) => {
      vp.scrollTop = 400;
      return { top: vp.scrollTop, end: vp.scrollHeight - vp.clientHeight };
    });
    expect(left.end - left.top).toBeGreaterThan(1000);
    // Up in history the tray folds into the composer. Reopen it in place.
    await page.getByRole('button', { name: "Show this thread's work" }).click();
    await page.getByRole('button', { name: 'Working Review the filings', exact: true }).click();
    await expect(page.getByText('From main agent')).toBeVisible();

    await page.locator('[data-panel-toggle="panel"]').click();
    await expect(page.locator('[data-panel-chat]')).toHaveCount(0);
    await expect.poll(() => viewport(page).evaluate((vp) => vp.scrollTop)).toBeCloseTo(left.top, -1);
    await releaseSSE('panel-closed');
  });

  // Each subagent tab keeps its place across a visit to another.
  test('puts a subagent transcript back where the reader left it after another subagent', async ({ page }) => {
    await resetMockServer();
    await openThread(page);
    await page.setViewportSize({ width: 1280, height: 720 });
    const events = twoSubagentsTurn();
    events.at(-1).holdUntil = 'tasks-visited';
    await configureSSE({ method: 'POST', path: `/api/v1/threads/${TH}/messages`, events, delay: 5 });
    await send(page, 'Review the filings and the guidance');
    await expect(page.getByText('Both underway.', { exact: false })).toBeVisible();
    const sidebar = page.getByRole('complementary');
    await expect(sidebar).toBeVisible();
    await expect(sidebar.getByText(/Lead Agent|Review the filings|Check the guidance/)).toHaveCount(0);
    await expect(sidebar.getByRole('button', { name: /^(Expand|Collapse) agents$/ })).toHaveCount(0);
    const scrollerOf = (marker) => `[...document.querySelectorAll('main .overflow-auto')].find((el) => el.clientHeight > 0 && el.textContent.includes('${marker}'))`;

    await page.getByRole('button', { name: 'Open Status', exact: true }).click();
    await page.locator('[data-status-section="working"]').getByText('Review the filings').click();
    await expect(page.getByText('Finding 40:', { exact: false })).toBeVisible();
    const left = await page.evaluate((find) => {
      const vp = new Function(`return ${find}`)();
      vp.scrollTop = 300;
      return { top: vp.scrollTop, end: vp.scrollHeight - vp.clientHeight };
    }, scrollerOf('Finding 1:'));
    expect(left.end - left.top).toBeGreaterThan(500);
    await page.waitForTimeout(300);

    const filings = page.locator('[data-panel-chat="task:filings"]');
    await filings.getByRole('button', { name: 'Instruct' }).click();
    await filings.getByRole('textbox').fill('Recheck the margins');
    await page.getByRole('button', { name: '2 subagents · 2 running', exact: true }).click();
    await page.getByRole('button', { name: /Check the guidance.*research subagent/i }).click();
    await expect(page.getByText('Guide note 40:', { exact: false })).toBeVisible();
    await expect(page.locator('.file-panel-tabs [role="tab"]').filter({ hasText: /Review the filings|Check the guidance/ })).toHaveCount(2);
    const guidance = page.locator('[data-panel-chat="task:guidance"]');
    await guidance.getByRole('button', { name: 'Instruct' }).click();
    await expect(guidance.getByRole('textbox')).toHaveValue('');
    await page.getByRole('tab', { name: /Review the filings/ }).click();
    await expect(filings.getByRole('textbox')).toHaveValue('Recheck the margins');
    await releaseSSE('tasks-visited');
    await expect(page.getByText('Finding 1:', { exact: false })).toBeAttached();
    await expect.poll(() => page.evaluate((find) => new Function(`return ${find}`)().scrollTop, scrollerOf('Finding 1:'))).toBeCloseTo(left.top, -1);
  });
});

test.describe('a reply that outgrows the view, for a reader who stays put', () => {
  // The default: the follow lets go where it would have begun to carry the
  // reader, so the page they are reading does not move, and the jump is
  // offered in its place.
  const longReply = (...gates) => {
    const events = [];
    for (const gate of gates) {
      // Well past what the view holds, whichever font the text is set in.
      for (let i = 0; i < 9; i++) events.push({ ...sseEvents.messageChunk(`${PARA.repeat(3)}\n\n`), delayAfter: 60 });
      events.push({ ...sseEvents.messageChunk(`${PARA}\n\n`), holdUntil: gate });
    }
    events.push(sseEvents.finishStop(), sseEvents.creditUsage());
    return events;
  };
  const pill = (page) => page.locator('.jump-to-latest-pill');
  const liveMark = (page) => pill(page).locator('.breathing-dot');
  /** The view once the send's scroll has brought the message to its place. */
  const pinned = async (page) => {
    await expect.poll(async () => Math.abs((await view(page)).userTop - PIN_GAP)).toBeLessThanOrEqual(1);
    return view(page);
  };

  test.beforeEach(async ({ page }) => {
    await resetMockServer();
    await openThread(page);
    await page.setViewportSize({ width: 1280, height: 720 });
  });

  test('leaves the view on the pinned message, offers the jump, and follows again from it', async ({ page }) => {
    await configureSSE({ method: 'POST', path: `/api/v1/threads/${TH}/messages`, events: longReply('outgrown', 'rejoined', 'done'), delay: 20 });
    await send(page, QUESTION);
    // Nine paragraphs are more than the view holds.
    await expect.poll(async () => (await view(page)).fromBottom, { timeout: 20000 }).toBeGreaterThan(200);
    await expect(pill(page)).toHaveAttribute('data-state', 'open');
    const parked = await pinned(page);
    // The turn's own mark is under the fold, so the jump carries it.
    await expect(liveMark(page)).toHaveCount(1);
    // More of the reply moves nothing.
    await releaseSSE('outgrown');
    await expect.poll(async () => (await view(page)).fromBottom).toBeGreaterThan(parked.fromBottom + 200);
    expect((await view(page)).top).toBe(parked.top);
    // The jump is a request to be carried, which lasts for the rest of the reply.
    await pill(page).click();
    await expect.poll(async () => (await view(page)).fromBottom).toBeLessThanOrEqual(AT_END);
    await expect(pill(page)).toHaveAttribute('data-state', 'closed');
    const height = () => page.evaluate(() => document.querySelector('main [data-transcript-content]').closest('.overflow-auto').scrollHeight);
    const before = await height();
    await releaseSSE('rejoined');
    await expect.poll(height).toBeGreaterThan(before + 200);
    await expect.poll(async () => (await view(page)).fromBottom).toBeLessThanOrEqual(NEAR_END);
    await expect(pill(page)).toHaveAttribute('data-state', 'closed');
    await releaseSSE('done');
  });

  test('stays where it is through the end of the turn', async ({ page }) => {
    await configureSSE({ method: 'POST', path: `/api/v1/threads/${TH}/messages`, events: longReply('outgrown'), delay: 20 });
    await send(page, QUESTION);
    await expect.poll(async () => (await view(page)).fromBottom, { timeout: 20000 }).toBeGreaterThan(200);
    const parked = await pinned(page);
    await expect(liveMark(page)).toHaveCount(1);
    await releaseSSE('outgrown');
    await expect(streaming(page)).toHaveCount(0, { timeout: 15000 });
    // A finished reply is not marked as running.
    await expect(liveMark(page)).toHaveCount(0);
    // Past the fold the settled turn makes of its work.
    await page.waitForTimeout(1200);
    const settled = await view(page);
    expect(settled.top).toBe(parked.top);
    expect(Math.abs(settled.userTop - PIN_GAP)).toBeLessThanOrEqual(1);
    await expect(pill(page)).toHaveAttribute('data-state', 'open');
  });

  // A hidden tab renders nothing, so the reply outgrows the view with no
  // growth reported, and the tab's return finds the end already out of sight.
  // No test browser hides a page, so the observers are held back here as a
  // hidden tab holds them, and delivered after the return as it delivers them.
  test('stays on the pinned message when the reply outgrew the view in a hidden tab', async ({ page }) => {
    await page.addInitScript(() => {
      const Native = window.ResizeObserver;
      const held = [];
      window.ResizeObserver = class extends Native {
        constructor(report) {
          super((entries, observer) => {
            if (window.__away) held.push(() => report(entries, observer));
            else report(entries, observer);
          });
        }
      };
      Object.defineProperty(document, 'visibilityState', { configurable: true, get: () => (window.__away ? 'hidden' : 'visible') });
      window.__leave = () => {
        window.__away = true;
        document.dispatchEvent(new Event('visibilitychange'));
      };
      window.__return = () => {
        window.__away = false;
        document.dispatchEvent(new Event('visibilitychange'));
        requestAnimationFrame(() => held.splice(0).forEach((run) => run()));
      };
    });
    const opening = 'Mostly yields, not mix.';
    await configureSSE({
      method: 'POST',
      path: `/api/v1/threads/${TH}/messages`,
      events: [
        sseEvents.messageChunk(`${opening}\n\n`),
        { ...sseEvents.messageChunk(`${PARA}\n\n`), holdUntil: 'away' },
        ...longReply('outgrown'),
      ],
      delay: 20,
    });
    await send(page, QUESTION);
    await expect(page.getByText(opening)).toBeVisible();
    await expect.poll(async () => (await view(page)).userTop, { timeout: 3000 }).toBeCloseTo(PIN_GAP, 0);
    const pinned = await view(page);

    await page.evaluate(() => window.__leave());
    await releaseSSE('away');
    await expect.poll(async () => (await view(page)).fromBottom, { timeout: 20000 }).toBeGreaterThan(200);
    await page.evaluate(() => window.__return());

    await expect(pill(page)).toHaveAttribute('data-state', 'open');
    await expect(liveMark(page)).toHaveCount(1);
    const back = await view(page);
    expect(back.top).toBe(pinned.top);
    expect(Math.abs(back.userTop - PIN_GAP)).toBeLessThanOrEqual(1);
    await releaseSSE('outgrown');
  });

  /** Streams a reply that fits under the pinned message, held before its
   *  last chunk at gate `held` (and `more` after it), in a window sized to
   *  leave it a few pixels to spare: one more wrapped line, or a slightly
   *  shorter view, outgrows it. Returns that window's height. */
  async function fitPinnedReply(page, held, more = []) {
    // Tall enough that the reply fits while it streams in any font: one that
    // outgrew the view then would be let go of by its growth, not the rewrap.
    // At 720 the macOS fonts already outgrow it by a few pixels.
    await page.setViewportSize({ width: 1280, height: 1100 });
    await configureSSE({
      method: 'POST',
      path: `/api/v1/threads/${TH}/messages`,
      events: [
        ...Array.from({ length: 2 }, () => sseEvents.messageChunk(`${PARA.repeat(3)}\n\n`)),
        sseEvents.messageChunk(`${PARA.repeat(2)}\n\n`),
        { ...sseEvents.messageChunk(`${PARA}\n\n`), holdUntil: held },
        ...more,
        sseEvents.finishStop(),
        sseEvents.creditUsage(),
      ],
      delay: 20,
    });
    await send(page, QUESTION);
    await expect.poll(async () => (await view(page)).userTop, { timeout: 3000 }).toBeCloseTo(PIN_GAP, 0);
    const reply = page.locator('[data-message-role="assistant"]').last();
    await expect(reply.locator('p')).toHaveCount(3, { timeout: 15000 });
    await expect(reply.locator('p').nth(2)).toContainText(PARA.repeat(2).trim());
    // Past the send's landing, which owns the view until it ends.
    await page.waitForTimeout(500);
    // The window is sized to what the reply takes, in whichever font it is
    // set, so that it fits with a few pixels to spare and one more wrapped
    // line is enough to outgrow it.
    const spare = await page.evaluate(() => {
      const content = document.querySelector('main [data-transcript-content]');
      return content.closest('.overflow-auto').clientHeight - content.parentElement.getBoundingClientRect().height;
    });
    expect(spare).toBeGreaterThan(0);
    await expect(pill(page)).toHaveAttribute('data-state', 'closed');
    const height = page.viewportSize().height - Math.floor(spare) + 12;
    await page.setViewportSize({ width: 1280, height });
    await page.waitForTimeout(500);
    // It fits: the end is where the pin put the view.
    expect((await view(page)).fromBottom).toBeLessThanOrEqual(AT_END);
    await expect(pill(page)).toHaveAttribute('data-state', 'closed');

    return height;
  }

  // The file panel opening, or the window narrowing, rewraps a reply that
  // fitted into one that does not.
  test('stays on the pinned message when a narrower window is what takes the end out of view', async ({ page }) => {
    const height = await fitPinnedReply(page, 'narrowed');
    // A pixel first, which rewraps nothing: the next step must still be judged.
    await page.setViewportSize({ width: 1279, height });
    await page.waitForTimeout(100);
    await page.setViewportSize({ width: 790, height });
    await expect.poll(async () => (await view(page)).fromBottom).toBeGreaterThan(20);
    // Past the second the rewrap holds its row for.
    await page.waitForTimeout(1500);
    const narrowed = await view(page);
    expect(Math.abs(narrowed.userTop - PIN_GAP)).toBeLessThanOrEqual(2);
    expect(narrowed.fromBottom).toBeGreaterThan(20);
    await expect(pill(page)).toHaveAttribute('data-state', 'open');
    await releaseSSE('narrowed');
  });

  // A shorter window, or a keyboard, takes the end of a reply that just fitted
  // out of view with nothing rewrapped: let go as the narrower window is, not
  // carried to the end and back. A corner drag resizes a pixel at a time,
  // width and height in the same frame: each step must leave the message
  // where it is, so the steps add up to the end leaving the view, and each
  // step after the one that lets go must leave the reader let go.
  test('stays on the pinned message when a shorter window is what takes the end out of view', async ({ page }) => {
    const height = await fitPinnedReply(page, 'shortened');
    const userTop = () => {
      const vp = document.querySelector('main [data-transcript-content]').closest('.overflow-auto');
      const users = vp.querySelectorAll('[data-message-role="user"]');
      return { userTop: users[users.length - 1].getBoundingClientRect().top - vp.getBoundingClientRect().top };
    };
    // Every frame of the drag, so a hop that a later chunk would put back is seen.
    await sampleFrames(page, userTop);
    // The window leaves the reply 12px to spare, so it is let go 14px in. Just
    // past that the height alone wavers, a pixel taller and five shorter,
    // where the end is a few pixels away, then the corner goes on a pixel at a
    // time. Each step is [narrower, shorter].
    const steps = [...Array(16).fill([1, 1]), ...Array(8).fill([[0, -1], [0, 5]]).flat(), ...Array(12).fill([1, 1])];
    let width = 1280;
    let shorter = height;
    for (const [dw, dh] of steps) {
      width -= dw;
      shorter -= dh;
      await page.setViewportSize({ width, height: shorter });
      // A frame or two apiece, so no two steps reach the observer as one.
      await page.waitForTimeout(40);
    }
    await expect.poll(async () => (await view(page)).fromBottom).toBeGreaterThan(20);
    await page.waitForTimeout(500);
    const tops = (await stopSampling(page)).map((s) => s.userTop);
    expect(Math.max(...tops.map((top) => Math.abs(top - PIN_GAP)))).toBeLessThanOrEqual(2);
    await expect(pill(page)).toHaveAttribute('data-state', 'open');

    // Back to where it fits, and shorter again: still let go, still in place.
    await page.setViewportSize({ width: 1280, height });
    await page.waitForTimeout(500);
    await page.setViewportSize({ width: 1280, height: height - 60 });
    await page.waitForTimeout(500);
    const again = await view(page);
    expect(Math.abs(again.userTop - PIN_GAP)).toBeLessThanOrEqual(2);
    expect(again.fromBottom).toBeGreaterThan(20);
    await expect(pill(page)).toHaveAttribute('data-state', 'open');
    await releaseSSE('shortened');
  });

  // A rewrap holds the row at the top until the window stops resizing. When
  // that hold ends with the reply fitting again, the reader is still let go:
  // the next chunk grows below them, it does not carry them off.
  test('stays let go when the window is put back and the reply grows again', async ({ page }) => {
    const height = await fitPinnedReply(page, 'restored', paragraphs(4));
    await page.setViewportSize({ width: 790, height });
    await expect(pill(page)).toHaveAttribute('data-state', 'open');
    await page.setViewportSize({ width: 1280, height });
    // Past the second the rewrap holds its row for.
    await page.waitForTimeout(1500);
    expect((await view(page)).fromBottom).toBeLessThanOrEqual(AT_END);
    await releaseSSE('restored');
    // The typewriter is still writing the last of it when the turn ends.
    await expect.poll(async () => (await view(page)).fromBottom, { timeout: 15000 }).toBeGreaterThan(200);
    await expect(streaming(page)).toBeHidden({ timeout: 15000 });
    expect(Math.abs((await view(page)).userTop - PIN_GAP)).toBeLessThanOrEqual(2);
    await expect(pill(page)).toHaveAttribute('data-state', 'open');
  });
});
