// Replay a reply paid for by the deployment after the user connected a key.
// Exercise both popovers in the real composer, including its portaled layout.
import { test, expect, mockAPI, configureSSE } from './fixtures.js';
import { defaultResponses, sampleThread, sseEvents } from './helpers/mockResponses.js';
import { chatViewOverrides, TH } from './helpers/chatScenario.js';

const FROM = 'claude-sonnet-5-5';
const TO = 'deepseek-flash';
const DEFAULT = 'claude-sonnet-5';

async function openFallback(page, target) {
  const thread = sampleThread({ llm_model: FROM });
  await mockAPI(page, {
    ...chatViewOverrides({ threads: [thread] }),
    'GET /users/me/preferences': {
      ...defaultResponses['GET /users/me/preferences'],
      model_preference: { preferred_model: DEFAULT, default_model_scope: 'ask' },
    },
    'GET /models': {
      models: { anthropic: { models: [FROM, DEFAULT] }, deepseek: { models: [TO] } },
      model_metadata: {
        [FROM]: { display_name: 'Claude Sonnet 5.5', provider: 'anthropic' },
        [DEFAULT]: { display_name: 'Claude Sonnet 5', provider: 'anthropic' },
        [TO]: { display_name: target, provider: 'deepseek' },
      },
    },
    'GET /oauth/*/status': { connected: false, state: 'disconnected' },
    'GET /users/me/api-keys': {
      byok_enabled: true,
      providers: [
        { provider: 'anthropic', has_key: true, masked_key: '(server)' },
        { provider: 'deepseek', has_key: true, masked_key: 'sk-...abcd' },
      ],
    },
    [`PATCH /threads/${TH}`]: (route) => {
      Object.assign(thread, route.request().postDataJSON());
      return route.fulfill({ json: thread });
    },
  });
  await configureSSE({
    method: 'GET', path: `/api/v1/threads/${TH}/messages/replay`, delay: 5,
    events: [
      sseEvents.userMessage('Summarize the quarter.'),
      { event: 'model_fallback', data: {
        thread_id: TH, turn_index: 0, agent: 'main', from_model: FROM, to_model: TO, to_paid_by: 'platform',
      } },
      sseEvents.messageChunk('Revenue grew 14% year over year.'), sseEvents.finishStop(), sseEvents.replayDone(),
    ],
  });
  await page.goto(`/chat/t/${TH}`);
}

async function checkLayout(notice) {
  await expect(notice.getByRole('button')).toHaveCount(2);
  await expect.poll(() => notice.evaluate((el) => {
    const box = document.querySelector('[data-composer-box]').getBoundingClientRect();
    const pop = el.getBoundingClientRect();
    const [first, second] = [...el.querySelectorAll('button')].map((b) => b.getBoundingClientRect());
    return {
      inside: pop.left >= Math.max(0, box.left) - 1 && pop.right <= Math.min(innerWidth, box.right) + 1,
      fits: el.scrollWidth <= el.clientWidth,
      oneRow: Math.abs(first.top - second.top) < 1 && first.right <= second.left,
    };
  })).toEqual({ inside: true, fits: true, oneRow: true });
}

for (const locale of ['en-US', 'zh-CN']) {
  test.describe(locale, () => {
    test.use({ locale, colorScheme: 'dark' });
    for (const width of [1440, 320]) {
      test(`fallback, default and existing threads at ${width}px`, async ({ page }) => {
        const zh = locale === 'zh-CN';
        const target = width === 320 ? 'VeryLongCustomModelNameWithoutAnyNaturalBreakPointsForWrapping' : 'DeepSeek-V4.1-Flash';
        await page.setViewportSize({ width, height: 900 });
        await openFallback(page, target);
        const notice = page.locator('[data-composer-notice]');
        await expect(notice).toContainText(zh ? '切换后将使用 你的密钥' : 'Your key will be used if you switch.', { timeout: 12000 });
        await expect(notice).toContainText(target);
        await checkLayout(notice);
        if (zh && width === 1440) expect((await notice.boundingBox()).width).toBeLessThan(320);

        await notice.getByRole('button', { name: zh ? '切换模型' : 'Switch model' }).click();
        await expect(notice.locator('strong')).toContainText(target);
        await expect(notice).toContainText(zh ? '当前默认模型是 Claude Sonnet 5。' : 'Your current default is Claude Sonnet 5.');
        await checkLayout(notice);

        await notice.getByRole('button', { name: zh ? '设为默认' : 'Make default' }).click();
        await expect(notice.getByRole('radiogroup')).toHaveAccessibleName(
          zh ? `将 ${target} 设为默认模型？` : `Make ${target} your default model?`,
        );
        await expect(notice.getByRole('radio', { checked: true })).toHaveValue('new_threads');
        await expect(notice.getByRole('radio', { checked: false })).toHaveAccessibleName(/Claude Sonnet 5/);
        await checkLayout(notice);
      });
    }
  });
}
