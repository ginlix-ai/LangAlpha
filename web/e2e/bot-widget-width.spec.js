/**
 * A widget in a bot's chat is as wide as the frame ShowWidget's render check
 * draws it in, so what the agent saw fit fits for the reader. The chat's width
 * is CSS and the check's a number in the backend: this holds the first to
 * `widget_width.json`, and the backend's suite the second.
 */
import widths from '../src/lib/__tests__/__fixtures__/widget_width.json' with { type: 'json' };
import { configureSSE, expect, mockAPI, resetMockServer, test } from './fixtures.js';
import { TH, WS, chatViewOverrides, replayNothing, send } from './helpers/chatScenario.js';
import { sampleThread, sseEvents } from './helpers/mockResponses.js';

const CARDS = `<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:8px">${
  ['Payrolls', 'Unemployment', 'Hike odds', 'Next FOMC'].map((name) => `<div style="background:var(--color-bg-subtle);border-radius:8px;padding:14px">${name}</div>`).join('')
}</div>`;

test('a widget in a bot\'s chat has the width its render check had', async ({ page }) => {
  await resetMockServer();
  await page.setViewportSize({ width: 1440, height: 900 });
  const bot = {
    bot_id: 'b1', thread_id: TH, thread_workspace_id: WS, name: 'Rio', handle: 'rio',
    description: 'Research briefs', reach: 'all', workspace_id: null, conversation: null, settings: {},
  };
  await mockAPI(page, {
    ...chatViewOverrides({ threads: [sampleThread({ bot_role: 'conversation', bot_id: bot.bot_id, title: bot.name })] }),
    'GET /features': { features: [{ key: 'bots', enabled: true }] },
    'GET /bots': { bots: [bot] },
  });
  await replayNothing();
  await page.goto(`/chat/t/${TH}`);
  await expect(page.locator('[data-handoff="composer"] textarea')).toBeEnabled();
  await configureSSE({ method: 'POST', path: `/api/v1/threads/${TH}/messages`, events: [
    sseEvents.toolCalls([{ name: 'ShowWidget', args: { title: 'Week ahead' }, id: 'toolu_widget' }]),
    sseEvents.finishToolCalls(),
    { event: 'artifact', data: { thread_id: TH, artifact_type: 'html_widget', artifact_id: 'toolu_widget', payload: { title: 'Week ahead', html: CARDS } } },
    sseEvents.toolCallResult('toolu_widget', 'Shown to the user: Week ahead.'),
    sseEvents.finishStop(),
    sseEvents.creditUsage(),
  ], delay: 30 });
  await send(page, 'What is on this week?');

  const frame = page.locator('[data-bot-media] iframe');
  await expect.poll(() => frame.evaluate((el) => el.getBoundingClientRect().width)).toBe(widths.desktopFrame);
});
