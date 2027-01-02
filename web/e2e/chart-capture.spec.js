/**
 * A picture of the chart is the chart on screen: attached from the panel beside
 * a conversation, or asked for by the agent.
 */
import { mockAPI, test, expect } from './fixtures.js';
import { bars } from './market-view-helpers.js';
import { TH, chatViewOverrides, replayNothing } from './helpers/chatScenario.js';

/** Opens TH with SPY's chart beside it, and lays a magenta mark over the chart as an agent's card would sit. */
async function openChart(page) {
  await mockAPI(page, { ...chatViewOverrides(), 'GET /market-data/daily/stocks/SPY': { data: bars } });
  await replayNothing();
  await page.setViewportSize({ width: 1680, height: 1000 });
  await page.goto(`/chat/t/${TH}`);
  await page.waitForSelector('textarea', { timeout: 10000 });
  await page.locator('button[title="Workspace Files"]').click();
  await page.getByRole('button', { name: 'Chart', exact: true }).first().click();
  const chart = page.locator('.market-chart-container');
  await expect(chart.locator('.chart-indicators')).toContainText(/MA20: \d/, { timeout: 15000 });
  // The readout fills while the panel is still hidden, when the chart has no view to send.
  await expect(chart).toBeVisible();
  await chart.evaluate((el) => {
    const mark = document.createElement('div');
    mark.style.cssText = 'position:absolute;left:200px;top:300px;width:40px;height:40px;z-index:99;background:rgb(255,0,255)';
    el.appendChild(mark);
  });
  return chart;
}

/** Where the mark's middle is on screen, relative to the chart, and what the picture holds there. */
const markIn = (chart, png) => chart.evaluate(async (el, src) => {
  const image = new Image();
  image.src = src;
  await image.decode();
  const canvas = Object.assign(document.createElement('canvas'), { width: image.width, height: image.height });
  const ctx = canvas.getContext('2d');
  ctx.drawImage(image, 0, 0);
  const box = el.getBoundingClientRect();
  const mark = el.lastElementChild.getBoundingClientRect();
  const scale = image.width / box.width;
  return {
    size: [Math.round(image.width / scale), Math.round(image.height / scale)],
    screen: [Math.round(box.width), Math.round(box.height)],
    pixel: [...ctx.getImageData((mark.x - box.x + 20) * scale, (mark.y - box.y + 20) * scale, 1, 1).data],
  };
}, png);

/** A capture waits two frames before it copies the page. Holds the next one's wait until `releaseFrames`. */
const holdFrames = (page) => page.evaluate(() => {
  const frame = window.requestAnimationFrame;
  const timer = window.setTimeout;
  window.setTimeout = (fn, ms, ...rest) => {
    if (ms !== 100) return timer(fn, ms, ...rest);
    // Its fallback for a tab that draws no frames, set right before it asks for one.
    window.setTimeout = timer;
    window.requestAnimationFrame = (then) => {
      window.requestAnimationFrame = frame;
      window.releaseFrames = () => frame(then);
      return 0;
    };
    return 0;
  };
});

test('Add to context sends the chart as it stood on screen, with what is drawn over it', async ({ page }) => {
  const chart = await openChart(page);
  await page.getByRole('button', { name: 'Add chart to context' }).click();
  await expect(page.locator('.widget-deck-card-thumb-img')).toBeVisible();

  const sent = page.waitForRequest((r) => r.method() === 'POST' && r.url().endsWith(`/threads/${TH}/messages`));
  await page.locator('textarea').fill('What do you see?');
  await page.locator('textarea').press('Enter');
  const body = (await sent).postDataJSON();

  const image = body.additional_context.find((c) => c.type === 'image');
  const { size, screen, pixel } = await markIn(chart, image.data);
  expect(size).toEqual(screen);
  expect(pixel).toEqual([255, 0, 255, 255]);
  const card = body.additional_context.find((c) => c.type === 'widget');
  expect(card.text).toContain('Chart: SPY, Daily');
  // The room past the last bar is no date anyone is looking at.
  expect(card.text).toMatch(new RegExp(`On screen: \\S+ to ${new Date(bars.at(-1).time).toISOString().slice(0, 10)}`));
});

test('a plain chart answers the agent with the picture on screen, and only for its own view', async ({ page }) => {
  const chart = await openChart(page);
  const replies = [];
  await page.route('**/market-layouts/capture/*', (route) => {
    replies.push(route.request());
    return route.fulfill({ status: 204 });
  });
  const sent = page.waitForRequest((r) => r.method() === 'POST' && r.url().endsWith(`/threads/${TH}/messages`));
  await page.locator('textarea').fill('What do you make of this chart?');
  await page.locator('textarea').press('Enter');
  const body = (await sent).postDataJSON();
  expect(body.additional_context ?? []).toEqual([]);
  const [view] = body.chart_views;
  expect(view).toMatchObject({ symbol: 'SPY', timeframe: '1day', id: expect.any(String) });

  const ask = (view_id, request_id) => page.evaluate((detail) => {
    window.dispatchEvent(new CustomEvent('finance.layout_capture', { detail }));
  }, { view_id, request_id });
  await ask('69bff363-d125-4057-9ab6-8a013fd09928', 'someone-else');
  await ask(view.id, 'this-one');
  await expect.poll(() => replies.length).toBe(1);
  expect(replies[0].url()).toMatch(/\/capture\/this-one$/);
  const { png, report } = replies[0].postDataJSON();
  expect(report).toContain('Chart: SPY, Daily');
  const { size, screen, pixel } = await markIn(chart, png);
  expect(size).toEqual(screen);
  expect(pixel).toEqual([255, 0, 255, 255]);
});

test('a question typed while the picture is being taken waits for it', async ({ page }) => {
  await openChart(page);
  const sent = [];
  page.on('request', (r) => { if (r.method() === 'POST' && r.url().endsWith(`/threads/${TH}/messages`)) sent.push(r); });
  const box = page.locator('textarea');
  await box.fill('What do you see?');
  // Held, as a slow machine can otherwise finish the picture before the Enter reaches the page.
  await holdFrames(page);
  await page.getByRole('button', { name: 'Add chart to context' }).click();
  await page.waitForFunction(() => !!window.releaseFrames);
  await box.press('Enter');
  await expect(box).toHaveValue('What do you see?');
  await page.evaluate(() => window.releaseFrames());
  await expect(page.locator('.widget-deck-card-thumb-img')).toBeVisible();
  await expect(box).toHaveValue('What do you see?');
  expect(sent).toEqual([]);
  await box.press('Enter');
  await expect.poll(() => sent.length).toBe(1);
  expect(sent[0].postDataJSON().additional_context.map((c) => c.type)).toContain('image');
});

test('a chart that changed before its picture was taken is not sent as the one asked for', async ({ page }) => {
  await openChart(page);
  const replies = [];
  await page.route('**/market-layouts/capture/*', (route) => {
    replies.push(route.request().postDataJSON());
    return route.fulfill({ status: 204 });
  });
  const request = page.waitForRequest((r) => r.method() === 'POST' && r.url().endsWith(`/threads/${TH}/messages`));
  await page.locator('textarea').fill('What do you make of this chart?');
  await page.locator('textarea').press('Enter');
  const [view] = (await request).postDataJSON().chart_views;
  await holdFrames(page);
  await page.evaluate((view_id) => window.dispatchEvent(new CustomEvent('finance.layout_capture',
    { detail: { view_id, request_id: 'late' } })), view.id);
  await page.locator('.market-chart-container').getByRole('button', { name: '1m', exact: true }).click();
  await page.evaluate(() => window.releaseFrames());
  await expect.poll(() => replies.length).toBe(1);
  expect(replies[0]).toEqual({ error: 'unavailable' });
});

test('a layout switched before its picture was taken is described as it was drawn', async ({ page }) => {
  const layout = { name: 'Times', arrangement: 'stack', sessions: 20, panes: [{ symbol: '$symbol', study: 'price' }] };
  await mockAPI(page, {
    'GET /market-data/daily/stocks/AAPL': { data: bars },
    'GET /users/me/market-layouts': (route) => route.fulfill({ json: [{ id: 'times', revision: 1, layout }] }),
    'GET /market-data/intraday/stocks/AAPL': (route) => {
      const start = Date.parse(new URL(route.request().url()).searchParams.get('to') + 'T14:30:00Z');
      return route.fulfill({ json: { data: Array.from({ length: 20 }, (_, i) => ({
        time: start + i * 900000, open: 99 + i, high: 101 + i, low: 98 + i, close: 100 + i, volume: 50 })) } });
    },
  });
  await page.setViewportSize({ width: 1800, height: 1000 });
  await page.goto('/market?symbol=AAPL&layout=times');
  const picker = page.getByRole('button', { name: /Layout interval/ });
  await expect(picker).toHaveText('1D', { timeout: 15000 });
  await holdFrames(page);
  await page.getByRole('button', { name: 'Capture chart' }).click();
  await page.waitForFunction(() => !!window.releaseFrames);
  await picker.click();
  await page.getByRole('menuitemradio', { name: '15m', exact: true }).click();
  await expect(page.locator('.layout-pane output')).toHaveText('$119.00');
  await page.evaluate(() => window.releaseFrames());
  await expect(page.locator('img[alt="Chart"]')).toBeVisible();
  const sent = page.waitForRequest((r) => r.method() === 'POST' && r.url().endsWith('/messages'));
  await page.getByRole('textbox', { name: 'Message to the agent' }).fill('What is this?');
  await page.getByRole('textbox', { name: 'Message to the agent' }).press('Enter');
  const { description } = (await sent).postDataJSON().additional_context.find((c) => c.type === 'image');
  expect(description.split('\n')[0]).toBe('AAPL · Times · 15m');
  expect(description).toContain('"timeframe":"15min"');
});

test('a picture of a layout names the layout the message says is open', async ({ page }) => {
  await openChart(page);
  await page.locator('.layout-switch').click();
  await page.locator('.layout-choice').filter({ hasText: 'Pattern explorer' }).click();
  await page.frameLocator('[data-panel="monthly-returns"]').getByRole('button').first().waitFor({ timeout: 15000 });
  await page.getByRole('button', { name: 'Add chart to context' }).click();
  await expect(page.locator('.widget-deck-card-thumb-img')).toBeVisible();
  const sent = page.waitForRequest((r) => r.method() === 'POST' && r.url().endsWith(`/threads/${TH}/messages`));
  await page.locator('textarea').fill('What do you see?');
  await page.locator('textarea').press('Enter');
  const { additional_context, chart_views } = (await sent).postDataJSON();
  const { id, timeframes } = chart_views.find((v) => v.layout).layout;
  expect(additional_context.find((c) => c.type === 'widget').data).toMatchObject({ view: id, timeframes });
});
