/**
 * Coming back to a long chat that is still open. Its layout went with
 * `display: none`, and laying all of it out again was most of the wait on the
 * click, so only what is on screen is laid out first (useCheapReturn). The
 * rest must not show: the reader lands on the pixel they left, and stays.
 */
import { configureSSE, resetMockServer, mockAPI, test, expect } from './fixtures.js';
import { sseEvents, sampleThread } from './helpers/mockResponses.js';
import { WS, chatViewOverrides } from './helpers/chatScenario.js';

const LONG = 'b0000009-0000-4000-8000-000000000001';
const OTHER = 'b0000009-0000-4000-8000-000000000002';
const TURNS = 16;
const threads = [
  sampleThread({ thread_id: LONG, workspace_id: WS, title: 'The long chat', turn_count: TURNS }),
  sampleThread({ thread_id: OTHER, workspace_id: WS, title: 'Another chat', turn_count: 1 }),
];

function history(threadId, turns) {
  const at = (event, turn) => ({
    ...event,
    data: {
      ...event.data,
      thread_id: threadId,
      ...(event.data.turn_index !== undefined ? { turn_index: turn } : {}),
      ...(event.data.id ? { id: `${event.data.id}-${turn}` } : {}),
    },
  });
  const events = [];
  for (let turn = 0; turn < turns; turn++) {
    events.push(at(sseEvents.userMessage(`Question ${turn} in ${threadId.slice(-1)}`, turn), turn));
    // Uneven, so a guessed height could not pass for a kept one.
    events.push(at(sseEvents.messageChunk('A paragraph of the reply, long enough to wrap on any screen. '.repeat(4).concat('\n\n').repeat(2 + (turn % 5)), 'text', turn), turn));
    events.push(at(sseEvents.finishStop(turn), turn));
  }
  return [...events, sseEvents.replayDone(threadId)];
}

const row = (page, title) => page.locator('.sidebar-tree .nav-panel-row').filter({ hasText: title }).first();

/** Opens the long chat, where nothing but the app makes up for a height that turns out wrong. */
async function openLong(page) {
  await page.setViewportSize({ width: 1280, height: 800 });
  await resetMockServer();
  await mockAPI(page, {
    ...chatViewOverrides({ threads }),
    'GET /threads/*': (route) => route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify(threads.find((thread) => route.request().url().includes(thread.thread_id))),
    }),
  });
  await configureSSE({ method: 'GET', path: `/api/v1/threads/${LONG}/messages/replay`, events: history(LONG, TURNS), delay: 0 });
  await configureSSE({ method: 'GET', path: `/api/v1/threads/${OTHER}/messages/replay`, events: history(OTHER, 1), delay: 0 });

  await page.goto(`/chat/t/${LONG}`);
  await expect(page.getByText(`Question ${TURNS - 1} in 1`)).toBeVisible({ timeout: 15_000 });
  await page.evaluate(() => {
    const transcript = document.querySelector('[data-transcript-content]');
    let scroller = transcript;
    while (!/auto|scroll/.test(getComputedStyle(scroller).overflowY)) scroller = scroller.parentElement;
    // Safari's, where nothing makes up for a height that turns out wrong.
    scroller.style.overflowAnchor = 'none';
    window.chat = {
      transcript,
      scroller,
      messages: [...transcript.querySelectorAll('[data-message-id]')],
      toEnd: () => scroller.scrollHeight - scroller.clientHeight - scroller.scrollTop,
      at: (el) => Math.round(el.getBoundingClientRect().top),
    };
  });
}

/** Leaves the long chat mid-way with `change` made to it meanwhile, comes back,
 *  and follows the message the reader was on, frame by frame. */
async function leaveAndReturn(page, change = () => {}) {
  await openLong(page);
  await page.mouse.move(800, 400);
  await page.mouse.wheel(0, -1500);
  // Off the end, and the wheel's glide over.
  let toEnd = 0;
  await expect.poll(async () => {
    const was = toEnd;
    toEnd = await page.evaluate(() => window.chat.toEnd());
    return toEnd > 500 && toEnd === was;
  }).toBe(true);
  const left = await page.evaluate(() => {
    const { chat } = window;
    chat.reading = chat.messages.find((el) => el.getBoundingClientRect().bottom > 400);
    return chat.at(chat.reading);
  });

  await row(page, 'Another chat').click();
  await expect(page.getByText('Question 0 in 2')).toBeVisible();
  await page.evaluate(change);

  const back = await row(page, 'The long chat').evaluate(async (el) => {
    const { chat } = window;
    const skipped = () => chat.messages.filter((m) => m.hasAttribute('data-layout-skipped'));
    el.click();
    await Promise.resolve();
    const first = skipped();
    const onScreen = first.filter((m) => { const box = m.getBoundingClientRect(); return box.bottom > 0 && box.top < innerHeight; });
    const tops = [];
    do {
      await new Promise(requestAnimationFrame);
      tops.push(chat.at(chat.reading));
    } while (skipped().length);
    return { skipped: first.length, onScreen: onScreen.length, tops: [...new Set(tops)] };
  });
  return { left, ...back };
}

test('a long chat comes back where it was left, laid out on screen first', async ({ page }) => {
  const { left, skipped, onScreen, tops } = await leaveAndReturn(page);
  expect(skipped).toBeGreaterThan(0);
  expect(onScreen).toBe(0);
  expect(tops).toEqual([left]);
});

// A kept height that no longer holds is found out only as the message is laid
// out, frames later, and moves the text under a reader below it.
test('a message above the reader that grew meanwhile moves nothing', async ({ page }) => {
  const { left, skipped, tops } = await leaveAndReturn(page, () => {
    const more = document.createElement('div');
    more.style.height = '400px';
    window.chat.messages[4].firstElementChild.append(more);
  });
  expect(skipped).toBeGreaterThan(0);
  expect(tops).toEqual([left]);
});

test('a transcript narrower than it was left moves nothing once shown', async ({ page }) => {
  // As a side panel does that was still opening when the reader left.
  const { tops } = await leaveAndReturn(page, () => { window.chat.transcript.parentElement.style.paddingRight = '45%'; });
  expect(tops).toHaveLength(1);
});

// Making up for a height moves the view with nothing scrolled by the reader. A
// block landing in the same frame leaves the end further away, which would read
// as them leaving it if the scroll code did not know the move for its own.
test('a live reply is still followed after a message above it turns out taller', async ({ page }) => {
  await openLong(page);
  await configureSSE({
    method: 'POST',
    path: `/api/v1/threads/${LONG}/messages`,
    events: [
      ...Array.from({ length: 12 }, () => sseEvents.messageChunk('A paragraph of the reply, long enough to wrap on any screen. '.repeat(4).concat('\n\n'), 'text', TURNS)),
      { ...sseEvents.messageChunk('The last of it.\n\n', 'text', TURNS), delayAfter: 0 },
      { ...sseEvents.finishStop(TURNS), holdUntil: 'the reply may end' },
    ].map((event) => ({ ...event, data: { ...event.data, thread_id: LONG } })),
    delay: 10,
  });
  await page.locator('textarea').fill('Go on');
  await page.getByRole('button', { name: 'Send message', exact: true }).click();
  // The reply outgrows the view, and the jump takes the reader along with it.
  const jump = page.getByRole('button', { name: 'Scroll to latest message' });
  await jump.click();
  await expect(page.getByText('The last of it.')).toBeInViewport({ timeout: 15_000 });
  const toEnd = () => page.evaluate(() => {
    const shown = [...document.querySelectorAll('main [data-transcript-content]')].find((el) => el.offsetParent);
    const scroller = shown.closest('.overflow-auto');
    return scroller.scrollHeight - scroller.clientHeight - scroller.scrollTop;
  });
  await expect.poll(toEnd).toBeLessThan(1);
  // The jump holds the end a while (SETTLE_QUIET_MS); only the follow has it after.
  await page.waitForTimeout(1700);

  await row(page, 'Another chat').click();
  await expect(page.getByText('Question 0 in 2')).toBeVisible();
  await row(page, 'The long chat').evaluate(async (el) => {
    const block = (height) => Object.assign(document.createElement('div'), { style: `height: ${height}px` });
    el.click();
    await Promise.resolve();
    // One the second frame lays out, since the first takes the reader to the
    // end by itself, and the block lands as it is.
    const transcript = document.querySelector('[data-layout-skipped]').closest('[data-transcript-content]');
    const late = [...transcript.querySelectorAll('[data-layout-skipped]')].at(-6);
    late.firstElementChild.append(block(400));
    await new Promise((resolve) => {
      new MutationObserver((_, observer) => {
        observer.disconnect();
        transcript.append(block(200));
        resolve();
      }).observe(late, { attributeFilter: ['data-layout-skipped'] });
    });
  });
  await expect.poll(toEnd).toBeLessThan(1);
  await expect(jump).toBeHidden();
});
