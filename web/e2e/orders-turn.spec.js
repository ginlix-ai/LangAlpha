import { configureSSE, mockAPI, test, expect } from './fixtures.js';
import { TH, WS, chatViewOverrides } from './helpers/chatScenario.js';
import { sseEvents } from './helpers/mockResponses.js';

const attempt = '11111111-2222-4333-8444-555555555555';

const run = '22222222-2222-4333-8444-555555555555';

for (const [status, turn, replaced] of [['cancelled', 3], ['proposed', 0], ['filled', null], ['proposed', null], ['filled', 3, 'settled'], ['filled', 3, 'running'], ['filled', 3, 'unknown']]) {
  const target = replaced ? `the latest message after an edit (${replaced})` : turn == null ? 'the latest message without a saved turn' : `turn ${turn}`;
  test(`opens a ${status} order at ${target}`, async ({ page }) => {
    const timestamp = new Date().toISOString();
    const order = {
      attempt_id: attempt, thread_id: TH, workspace_id: WS, turn_index: turn, conversation_response_id: run, status,
      vendor: 'moomoo', action: 'place', mode: 'paper', created_at: timestamp, updated_at: timestamp,
      order: { asset_class: 'equity', instrument: { kind: 'equity', symbol: 'AAPL' }, side: 'buy', qty: '1', order_type: 'market' },
    };
    await mockAPI(page, {
      ...chatViewOverrides(),
      'GET /features': { features: [], packs: ['finance'] },
      'GET /orders': { items: [order], next_cursor: null },
      'GET /orders/facets': { vendors: ['moomoo'], modes: ['paper'], asset_classes: ['equity'], handed_off: false },
      [`GET /orders/${attempt}`]: order,
    });
    const request = 'Buy one share of AAPL in my paper account.';
    const events = [];
    for (let i = 0; i < 15; i++) {
      const meta = { thread_id: TH, turn_index: i };
      const content = i === turn && !replaced ? request : `Request number ${i}.`;
      const runId = i === turn && !replaced ? run : `other-${i}`;
      const active = i === turn && (replaced === 'running' || replaced === 'unknown');
      const identity = active ? (replaced === 'unknown' ? {} : { open_run_id: runId }) : { run_id: runId };
      events.push({ event: 'user_message', data: { ...meta, ...identity, content, timestamp, metadata: { msg_type: 'agent', workspace_id: WS } } });
      if (active) continue;
      const reply = { ...meta, agent: 'model:hist', id: `lc_run--hist${i}`, role: 'assistant', content_type: 'text' };
      events.push({ event: 'message_chunk', data: { ...reply, content: i === turn && !replaced ? 'Here is the AAPL paper order.' : 'Here is your account update. '.repeat(10) } });
      events.push({ event: 'message_chunk', data: { ...reply, content: '', finish_reason: 'stop' } });
    }
    events.push(sseEvents.replayDone());
    const replay = `/api/v1/threads/${TH}/messages/replay`;
    await configureSSE({ method: 'GET', path: replay, events, delay: 0 });
    const review = status === 'proposed';
    await page.goto('/plugins?tab=brokerages&view=orders' + (review ? '' : '&detail=order:' + attempt));
    const link = review ? page.getByTestId('order-review') : page.getByRole('link', { name: 'Open the conversation' });
    // Remember even a brief tint that clears before the final scroll settles.
    await page.evaluate(() => {
      window.orderHighlights = [];
      new MutationObserver((records) => {
        for (const { target } of records) {
          if (target.classList.contains('turn-focus-enter')) window.orderHighlights.push(target.textContent);
        }
      }).observe(document.body, { subtree: true, attributes: true, attributeFilter: ['class'] });
    });
    const highlights = () => page.evaluate(() => window.orderHighlights);
    // Each open loads the chat page and replays its history. Wait for that here,
    // so on a slow CPU it does not use up the time the scroll has to land.
    const openChat = () => Promise.all([
      page.waitForEvent('requestfinished', (request) => request.url().includes(replay)),
      link.click(),
    ]);
    await openChat();
    const latest = page.getByText('Request number 14.', { exact: true });
    const fallback = turn == null || replaced;
    const destination = fallback ? latest : page.getByText(request, { exact: true });
    await expect(destination).toBeInViewport();
    // Reopen a cached thread after scrolling away from the destination.
    await destination.hover();
    await page.mouse.wheel(0, fallback ? -920 : 920);
    await expect(destination).not.toBeInViewport();
    await page.goBack();
    await openChat();
    await expect(destination).toBeInViewport();
    if (fallback) {
      // The jump runs on the next animation frame after history is ready.
      await page.evaluate(() => new Promise((done) => requestAnimationFrame(() => requestAnimationFrame(done))));
      expect(await highlights()).toEqual([]);
    } else {
      await expect(latest).not.toBeInViewport();
      await expect.poll(highlights).toContainEqual(expect.stringContaining(request));
    }
  });
}
