/**
 * Opening a long thread: the newest turns show before the older ones are even
 * read, and the older ones go in above without moving what is being read.
 */
import { mockAPI, test, expect } from './fixtures.js';
import { sseEvents } from './helpers/mockResponses.js';
import { TH, chatViewOverrides } from './helpers/chatScenario.js';

const TURNS = 20;
const PARAGRAPH = 'The balance sheet remains net cash positive and free cash flow conversion improved again this quarter. '.repeat(3);

function turnEvents(turn, paragraphs) {
  const question = sseEvents.userMessage(`Question ${turn}`, turn);
  question.data.run_id = `run-${turn}`;
  const text = [...Array.from({ length: paragraphs }, () => PARAGRAPH), `Reply ${turn} ends here.`].join('\n\n');
  return [question, sseEvents.messageChunk(text, 'text', turn), sseEvents.finishStop(turn)];
}

/** Opens TH at `url`, served a page at a time; the older pages wait for
 *  `release`, and the status read for `status`. */
async function openPaged(page, url = `/chat/t/${TH}`, paragraphs = 6, status = Promise.resolve()) {
  const calls = [];
  let release;
  const released = new Promise((resolve) => { release = resolve; });
  await mockAPI(page, chatViewOverrides({
    threadStatus: async (route) => {
      calls.push('status');
      await status;
      return route.fulfill({ json: { can_reconnect: false, status: 'completed', latest_turn_index: TURNS - 1 } });
    },
  }));
  await page.route(`**/api/v1/threads/${TH}/messages/replay*`, async (route) => {
    const params = new URL(route.request().url()).searchParams;
    const before = params.get('before_turn');
    calls.push(before === null ? 'newest' : `before ${before}`);
    if (before !== null) await released;
    const end = Number(before ?? TURNS);
    const first = Math.max(0, end - Number(params.get('limit')));
    const events = [{ event: 'history_page', data: { first_turn_index: first, has_more: first > 0 } }];
    for (let turn = first; turn < end; turn++) events.push(...turnEvents(turn, paragraphs));
    events.push(sseEvents.replayDone());
    await route.fulfill({
      headers: { 'Content-Type': 'text/event-stream', 'Access-Control-Allow-Origin': '*' },
      body: events.map((e, i) => `id: ${i + 1}\nevent: ${e.event}\ndata: ${JSON.stringify(e.data)}\n\n`).join(''),
    });
  });
  await page.goto(url);
  return { calls, release };
}

const ending = (page, turn) => page.getByText(`Reply ${turn} ends here.`, { exact: true });
const topOf = async (locator) => (await locator.boundingBox()).y;

test('shows the newest turns while the older ones are still on their way, then fills them in', async ({ page }) => {
  const { calls, release } = await openPaged(page);
  await expect(ending(page, 19)).toBeInViewport({ timeout: 15_000 });
  await expect.poll(() => calls.at(-1)).toBe('before 15');
  await expect(ending(page, 14)).toHaveCount(0);

  const top = await topOf(ending(page, 19));
  release();
  await expect(ending(page, 0)).toHaveCount(1);
  for (let turn = 0; turn < TURNS; turn++) await expect(ending(page, turn)).toHaveCount(1);
  expect(Math.abs((await topOf(ending(page, 19))) - top)).toBeLessThanOrEqual(1);
});

test('asks for history only once the status is in, so no turn falls between the two', async ({ page }) => {
  let answer;
  const answered = new Promise((resolve) => { answer = resolve; });
  const { calls } = await openPaged(page, undefined, 6, answered);
  await expect.poll(() => calls).toContain('status');
  await page.waitForTimeout(1000);
  expect(calls.filter((call) => call !== 'status')).toEqual([]);
  answer();
  await expect(ending(page, 19)).toBeInViewport();
});

test('keeps the reader where they scrolled to while older turns go in above', async ({ page }) => {
  const { calls, release } = await openPaged(page);
  await expect(ending(page, 19)).toBeInViewport({ timeout: 15_000 });
  await expect.poll(() => calls.at(-1)).toBe('before 15');
  await ending(page, 17).hover({ force: true });
  await page.mouse.wheel(0, -300);
  await expect.poll(async () => {
    const before = await topOf(ending(page, 17));
    await page.waitForTimeout(150);
    return (await topOf(ending(page, 17))) - before;
  }).toBe(0);
  await expect(ending(page, 17)).toBeInViewport();

  const top = await topOf(ending(page, 17));
  release();
  await expect(ending(page, 0)).toHaveCount(1);
  expect(Math.abs((await topOf(ending(page, 17))) - top)).toBeLessThanOrEqual(1);
});

const MARKET = `/market?symbol=AAPL&thread=${TH}`;

// Safari has no scroll anchoring, so only the app keeps the newest reply in
// view there, and a slow page lands after the hold a thread opens with ends.
for (const [name, url] of [['chat', undefined], ['market chat', MARKET]]) {
  test(`the ${name} keeps the newest reply in view through a slow page with no scroll anchoring`, async ({ page }) => {
    await page.addInitScript(() => document.addEventListener('DOMContentLoaded', () => {
      const style = document.createElement('style');
      style.textContent = '* { overflow-anchor: none !important; }';
      document.head.append(style);
    }));
    const { calls, release } = await openPaged(page, url);
    await expect(ending(page, 19)).toBeInViewport({ timeout: 15_000 });
    await expect.poll(() => calls.at(-1)).toBe('before 15');
    await page.waitForTimeout(2500);
    const top = await topOf(ending(page, 19));
    release();
    await expect(ending(page, 0)).toHaveCount(1);
    expect(Math.abs((await topOf(ending(page, 19))) - top)).toBeLessThanOrEqual(1);
  });
}

test('the market chat keeps short replies in place as older turns fill the panel', async ({ page }) => {
  // Tall enough that the newest turns leave room above them.
  await page.setViewportSize({ width: 1280, height: 2400 });
  const { calls, release } = await openPaged(page, MARKET, 0);
  await expect(ending(page, 19)).toBeInViewport({ timeout: 15_000 });
  await expect.poll(() => calls.at(-1)).toMatch(/^before /);
  const top = await topOf(ending(page, 19));
  release();
  await expect(ending(page, 0)).toHaveCount(1);
  expect(Math.abs((await topOf(ending(page, 19))) - top)).toBeLessThanOrEqual(1);
});

test('the market chat fills in the older turns behind its newest too', async ({ page }) => {
  const { calls, release } = await openPaged(page, MARKET);
  await expect(ending(page, 19)).toBeInViewport({ timeout: 15_000 });
  await expect.poll(() => calls.at(-1)).toBe('before 15');
  const top = await topOf(ending(page, 19));
  release();
  await expect(ending(page, 0)).toHaveCount(1);
  expect(Math.abs((await topOf(ending(page, 19))) - top)).toBeLessThanOrEqual(1);
});
