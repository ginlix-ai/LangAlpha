/**
 * Opening a menu or a dialog over a long chat. Radix blocks the page behind
 * one from the body, and what the body changes reaches every element unless
 * something stops it, so the whole chat was restyled several times per open.
 * Out-of-view messages are left out (lib/offscreen.ts); the block itself must
 * still hold wherever the reader can point.
 */
import { configureSSE, resetMockServer, mockAPI, test, expect } from './fixtures.js';
import { sseEvents } from './helpers/mockResponses.js';
import { TH, chatViewOverrides } from './helpers/chatScenario.js';

const TURNS = 20;
const LIST = Array.from({ length: 60 }, (_, i) => `- point ${i} with **weight** and \`code\``).join('\n');

function history() {
  const events = [];
  for (let turn = 0; turn < TURNS; turn++) {
    for (const event of [sseEvents.userMessage(`Question ${turn}`, turn), sseEvents.messageChunk(LIST, 'text', turn), sseEvents.finishStop(turn)]) {
      const { id } = event.data;
      events.push({ ...event, data: { ...event.data, turn_index: turn, ...(id ? { id: `${id}-${turn}` } : {}) } });
    }
  }
  return [...events, sseEvents.replayDone()];
}

const row = (page) => page.locator('.sidebar-tree .nav-panel-row').last();

test.beforeEach(async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 800 });
  await resetMockServer();
  await mockAPI(page, chatViewOverrides());
  await configureSSE({ method: 'GET', path: `/api/v1/threads/${TH}/messages/replay`, events: history(), delay: 0 });
  await page.goto(`/chat/t/${TH}`);
  await expect(page.getByText(`Question ${TURNS - 1}`, { exact: true })).toBeVisible({ timeout: 15_000 });
  // The tree swaps in its drag layer at idle, which remounts its rows.
  await expect(page.locator('.sidebar-tree [data-ws-id] .nav-panel-row').first()).toHaveAttribute('aria-describedby', /.+/, { timeout: 15_000 });
});

/** The most elements one style pass covered while `act` ran, over the elements in the page. */
async function restyled(browser, page, act) {
  await browser.startTracing(page, { categories: ['devtools.timeline'] });
  await act();
  const { traceEvents } = JSON.parse((await browser.stopTracing()).toString());
  const passes = traceEvents.filter((e) => e.name === 'UpdateLayoutTree').map((e) => e.args.elementCount ?? 0);
  // Some pass has a count, or this would measure nothing and pass.
  expect(Math.max(...passes)).toBeGreaterThan(0);
  return Math.max(...passes) / await page.evaluate(() => document.getElementsByTagName('*').length);
}

test('a menu and the command palette leave the chat out of view unstyled', async ({ page, browser }) => {
  const menu = page.getByRole('menu');
  const palette = page.getByRole('dialog');
  // Once first, so nothing loaded for the first open is counted.
  const open = {
    menu: async () => { await row(page).click({ button: 'right' }); await expect(menu).toBeVisible(); },
    palette: async () => { await page.keyboard.press('ControlOrMeta+k'); await expect(palette).toBeVisible(); },
  };
  const close = async (layer) => {
    await page.keyboard.press('Escape');
    await expect(layer).toHaveCount(0);
    await expect(page.locator('body')).not.toHaveCSS('pointer-events', 'none');
  };
  for (const [name, layer] of [['menu', menu], ['palette', palette]]) {
    await open[name]();
    await close(layer);
    expect(await restyled(browser, page, open[name]), `${name} open`).toBeLessThan(0.5);
    expect(await restyled(browser, page, () => close(layer)), `${name} close`).toBeLessThan(0.5);
  }
});

test('a menu still blocks the chat behind it, and what scrolls into view under it', async ({ page }) => {
  await row(page).click({ button: 'right' });
  await expect(page.getByRole('menu')).toBeVisible();
  // What the pointer meets at the middle of the chat: the page itself, not a message.
  const met = () => page.evaluate(() => document.elementFromPoint(800, 300).tagName);
  expect(await met()).toBe('HTML');

  const moved = await page.evaluate(async () => {
    let scroller = document.querySelector('[data-transcript-content]');
    while (!/auto|scroll/.test(getComputedStyle(scroller).overflowY)) scroller = scroller.parentElement;
    const from = scroller.scrollTop;
    scroller.scrollTop = 0;
    await new Promise((done) => { requestAnimationFrame(() => requestAnimationFrame(done)); });
    return from - scroller.scrollTop;
  });
  expect(moved).toBeGreaterThan(1000);
  await expect.poll(met).toBe('HTML');

  await page.mouse.click(800, 300);
  await expect(page.getByRole('menu')).toHaveCount(0);
  await expect.poll(met).not.toBe('HTML');
});
