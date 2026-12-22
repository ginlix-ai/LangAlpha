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
    await configureSSE({ method: 'GET', path: `/api/v1/threads/${TH}/messages/replay`, events });
    const review = status === 'proposed';
    await page.goto('/plugins?tab=brokerages&view=orders' + (review ? '' : '&detail=order:' + attempt));
    const link = review ? page.getByTestId('order-review') : page.getByRole('link', { name: 'Open the conversation' });
    await link.click();
    const latest = page.getByText('Request number 14.', { exact: true });
    await expect(latest).toBeAttached();
    if (turn == null || replaced) {
      await expect(latest).toBeInViewport();
      if (turn == null) {
        // A second visit has a remembered position halfway through the thread.
        await latest.hover();
        await page.mouse.wheel(0, -920);
        await expect(latest).not.toBeInViewport();
        await page.goBack();
        await link.click();
        await expect(latest).toBeInViewport();
      }
    } else {
      await expect(page.getByText(request, { exact: true })).toBeInViewport();
      await expect(latest).not.toBeInViewport();
    }
  });
}
