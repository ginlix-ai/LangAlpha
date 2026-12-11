/**
 * A turn a Claude plan's limit stopped offers, on its card, to retry now or on
 * another model. The second opens the composer's picker and retries once the
 * pick has saved, on that model; shut with no pick, it retries nothing. Past
 * the reset the card is one line with Retry now.
 */
import { test, expect, configureSSE, getCapturedRequests, mockAPI, resetMockServer } from './fixtures.js';
import { defaultResponses, sampleThread, sseEvents } from './helpers/mockResponses.js';
import { TH, WS, chatViewOverrides } from './helpers/chatScenario.js';

const H = 3_600_000;
const FROM = 'gpt-plan-from';
const TO = 'gpt-plan-to';
const prefs = defaultResponses['GET /users/me/preferences'];

/** One asked turn, then two wake turns the plan stopped before they did anything. */
function replay(until) {
  const t0 = Date.now() - 9 * H;
  const iso = (ms) => new Date(ms).toISOString();
  const out = [
    { event: 'user_message', data: { thread_id: TH, turn_index: 0, content: 'Check back through the day.', timestamp: iso(t0), metadata: { msg_type: 'agent', workspace_id: WS } } },
    { event: 'message_chunk', data: { thread_id: TH, agent: 'model:hist', id: 'lc_run--h0', role: 'assistant', content: 'Set two checks.', content_type: 'text', turn_index: 0 } },
    { event: 'message_chunk', data: { thread_id: TH, agent: 'model:hist', id: 'lc_run--h0', role: 'assistant', content: '', content_type: 'text', finish_reason: 'stop', turn_index: 0 } },
  ];
  for (const turn of [1, 2]) {
    const at = iso(t0 + turn * H);
    out.push({ event: 'user_message', data: {
      thread_id: TH, turn_index: turn, content: '', timestamp: at, query_type: 'wakeup',
      metadata: { msg_type: 'agent', workspace_id: WS, wakeup: { notices: [{
        wakeup_id: `wk-${turn}`, short_id: `w_${turn}`, label: `check ${turn}`, kind: 'at', notice: 'fire',
        seq: 1, total: 1, last: true, skipped: 0, fired_at: at,
      }] } },
    } });
    out.push({ event: 'error', data: {
      thread_id: TH, turn_index: turn, type: 'claude_code_off', reason: 'plan_stopped',
      window: 'seven_day', until, credits_billed: false, error: "Your Claude plan's weekly limit is used up.",
    } });
  }
  out.push(sseEvents.replayDone());
  return out;
}

async function openThread(page, untilOffset, saves = []) {
  await resetMockServer();
  await mockAPI(page, {
    ...chatViewOverrides({ threads: [sampleThread({ llm_model: FROM })] }),
    // Starred, so the picker lists it on the tab it opens on.
    'GET /users/me/preferences': { ...prefs, other_preference: { ...prefs.other_preference, starred_models: [TO] } },
    'GET /models': { model_metadata: { [FROM]: { display_name: 'Plan From', provider: 'openai' }, [TO]: { display_name: 'Plan To', provider: 'openai' } } },
    [`GET /threads/${TH}/turns`]: {
      thread_id: TH,
      turns: [0, 1, 2].map((i) => ({ turn_index: i, edit_checkpoint_id: `e${i}`, regenerate_checkpoint_id: `r${i}` })),
      retry_checkpoint_id: 'r2',
    },
    [`PATCH /threads/${TH}`]: (route) => {
      const body = JSON.parse(route.request().postData() ?? '{}');
      saves.push(body);
      return route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify(sampleThread({ llm_model: body.llm_model })) });
    },
  });
  await configureSSE({ method: 'GET', path: `/api/v1/threads/${TH}/messages/replay`, events: replay(new Date(Date.now() + untilOffset).toISOString()), delay: 5 });
  await configureSSE({ method: 'POST', path: `/api/v1/threads/${TH}/retry`, events: [sseEvents.messageChunk('Back on it.', 'text', 2), sseEvents.finishStop(2)], delay: 10 });
  await page.goto(`/chat/t/${TH}`);
  await expect(page.locator('[data-check-end="stopped"]')).toBeVisible({ timeout: 10000 });
}

const retries = async () => (await getCapturedRequests()).filter((r) => r.method === 'POST' && r.url.includes('/retry'));

test.describe('a turn the plan stopped', () => {
  test('Retry now reruns it on the model the composer holds', async ({ page }) => {
    await openThread(page, 30 * H);
    await page.getByRole('button', { name: 'Retry now' }).click();
    await expect.poll(async () => (await retries()).length).toBe(1);
    expect((await retries())[0].body.llm_model).toBe(FROM);
    // The rerun's reply takes the stopped one's place, card and all, and
    // the older stop, no longer the newest turn, leaves only its fold.
    await expect(page.getByText('Back on it.')).toBeVisible();
    await expect(page.getByRole('button', { name: 'Retry now' })).toHaveCount(0);
    await expect(page.getByText('Claude plan limit reached', { exact: false })).toHaveCount(0);
  });

  test('Continue with another model reruns it on the pick, once the pick has saved', async ({ page }) => {
    const saves = [];
    await openThread(page, 30 * H, saves);
    await page.getByRole('button', { name: 'Continue with another model' }).click();
    const picker = page.getByRole('dialog');
    await expect(picker).toBeVisible();
    expect(await retries()).toHaveLength(0);
    await picker.getByRole('row').filter({ hasText: 'Plan To' }).click();
    await expect.poll(async () => (await retries()).length).toBe(1);
    expect(saves).toEqual([{ llm_model: TO }]);
    expect((await retries())[0].body.llm_model).toBe(TO);
  });

  test('a picker shut with no pick reruns nothing', async ({ page }) => {
    await openThread(page, 30 * H);
    await page.getByRole('button', { name: 'Continue with another model' }).click();
    await expect(page.getByRole('dialog')).toBeVisible();
    await page.keyboard.press('Escape');
    await expect(page.getByRole('dialog')).toBeHidden();
    await page.waitForTimeout(300);
    expect(await retries()).toHaveLength(0);
  });

  test('past the reset it is one line with Retry now', async ({ page }) => {
    await openThread(page, -H);
    await expect(page.getByText("This turn stopped at your Claude plan's weekly limit", { exact: false })).toBeVisible();
    await expect(page.getByRole('button', { name: 'Retry now' })).toBeVisible();
    await expect(page.getByRole('button', { name: 'Continue with another model' })).toHaveCount(0);
  });
});
