import { Buffer } from 'node:buffer';
import { configureSSE, getCapturedRequests, releaseSSE, resetMockServer, mockAPI, test, expect } from './fixtures.js';
import { defaultResponses, sampleWorkspace, sseEvents } from './helpers/mockResponses.js';
import { TH, WS, chatViewOverrides, replayNothing, send } from './helpers/chatScenario.js';
import { edgeOn, keyboardFocus, outlineOn, unpainted } from './helpers/focusPaint.js';

const SIDE = 'c0000001-0000-4000-8000-000000000001';

// The answer can render before the finish frame, and drafts can appear before replay finishes.
async function sendSide(pane) {
  await expect(pane.getByRole('button', { name: 'Send message' })).toBeEnabled();
  await pane.getByRole('textbox').press('Enter');
}

// Whether the focused side chat field shows a ring. The outline stays solid
// when held off, so forced colors has one to repaint, and the field never
// wears the focused-edge halo, which inside the box would draw a rectangle.
async function sideFieldRing(page) {
  const paint = await outlineOn(page, '[data-side-chat] textarea');
  expect(paint.focused).toBe(true);
  expect(paint.style).toBe('solid');
  expect(paint.shadow).toBe('none');
  return unpainted(paint.style, paint.color) ? 'quiet' : 'ringed';
}

// Reopen a saved side chat from the Side chats menu with the keyboard alone.
async function reopenByKeyboard(page, title) {
  await keyboardFocus(page, 'button[aria-label="Side chats"]');
  await page.keyboard.press('Enter');
  await expect(page.getByRole('button', { name: title, exact: true })).toBeFocused();
  await page.keyboard.press('Enter');
}

async function replaySavedSide() {
  await configureSSE({ method: 'GET', path: `/api/v1/threads/${SIDE}/messages/replay`, events: [
    { event: 'user_message', data: { thread_id: SIDE, turn_index: 0, content: 'What changed?', metadata: { msg_type: 'agent', workspace_id: WS } } },
    { event: 'message_chunk', data: { thread_id: SIDE, agent: 'model:hist', id: 'lc_run--side', role: 'assistant', content: 'Replayed side answer.', content_type: 'text', turn_index: 0 } },
    sseEvents.replayDone(),
  ] });
}

async function prepare(page, beforeCreate) {
  const calls = { forks: 0, deleted: 0, listings: 0, sends: [] };
  await resetMockServer();
  await mockAPI(page, {
    ...chatViewOverrides(),
    [`POST /threads/${TH}/side-chat`]: async (route) => {
      calls.forks++;
      await beforeCreate?.();
      return route.fulfill({ status: 201, json: { thread_id: SIDE } });
    },
    [`GET /threads/${TH}/side-chats`]: async (route) => {
      calls.listings++;
      const started = (await getCapturedRequests()).some(({ url, method, admitted }) =>
        method === 'POST' && url === `/api/v1/threads/${SIDE}/messages` && admitted);
      return route.fulfill({ json: started && !calls.deleted ? [{ thread_id: SIDE, title: 'What changed?' }] : [] });
    },
    [`GET /threads/${SIDE}/fork-count`]: { count: 0 },
    [`GET /threads/${SIDE}/status`]: { can_reconnect: false, status: 'idle' },
    [`DELETE /threads/${SIDE}`]: (route) => {
      calls.deleted++;
      return route.fulfill({ json: { success: true } });
    },
  });
  page.on('request', (request) => {
    if (request.method() === 'POST' && request.url().endsWith('/messages')) {
      calls.sends.push([new URL(request.url()).pathname, request.postData()]);
    }
  });
  await replayNothing();
  await configureSSE({ method: 'GET', path: `/api/v1/threads/${SIDE}/messages/replay`, events: [sseEvents.replayDone()] });
  const events = [{ event: 'metadata', data: { run_id: 'started' } }, sseEvents.messageChunk('Only in this side chat.'), sseEvents.finishStop(), sseEvents.creditUsage()]
    .map((event) => ({ ...event, data: { ...event.data, thread_id: SIDE } }));
  await configureSSE({ method: 'POST', path: `/api/v1/threads/${SIDE}/messages`, events, delay: 20 });
  return calls;
}

test('close keeps the side chat, reopening replays without resending, and Delete removes only the fork', async ({ page }) => {
  const calls = await prepare(page);
  await send(page, '/btw What changed?');
  const pane = page.locator('[data-side-chat]');
  await expect(pane.getByText('Only in this side chat.', { exact: true })).toBeVisible();
  expect(calls.forks).toBe(1);
  expect(calls.sends).toHaveLength(1);
  expect(calls.sends[0][1]).toContain('What changed?');
  expect(JSON.parse(calls.sends[0][1]).require_side_chat).toBe(true);
  expect(calls.sends[0][1]).not.toContain('/btw');
  await pane.getByRole('textbox').fill('Wait for me');
  await page.getByRole('button', { name: 'Side chats', exact: true }).click();
  await page.getByRole('button', { name: 'What changed?', exact: true }).click();
  await expect(pane).toHaveCount(1);
  await expect(pane.getByRole('textbox')).toHaveValue('Wait for me');
  await page.locator('textarea').first().fill('Keep this draft');
  const listings = calls.listings;
  await pane.getByRole('textbox').fill('Why?');
  await sendSide(pane);
  await expect.poll(() => calls.sends.length).toBe(2);
  await expect(pane.getByText('Only in this side chat.', { exact: true })).toHaveCount(2);
  expect(calls.listings).toBe(listings);
  expect(calls.sends.map(([path]) => path)).toEqual(Array(2).fill(`/api/v1/threads/${SIDE}/messages`));
  await page.getByRole('button', { name: 'Close What changed?' }).click();
  await expect(pane).toHaveCount(0);
  expect(calls.deleted).toBe(0);
  await expect(page.locator('textarea')).toHaveValue('Keep this draft');

  await replaySavedSide();
  const history = page.getByRole('button', { name: 'Side chats', exact: true });
  await history.click();
  await page.getByRole('button', { name: 'What changed?', exact: true }).click();
  await expect(pane.getByText('Replayed side answer.', { exact: true })).toBeVisible();
  expect(calls.forks).toBe(1);
  expect(calls.sends).toHaveLength(2);
  await pane.getByRole('textbox').fill('Another question');
  await sendSide(pane);
  await expect.poll(() => calls.sends.length).toBe(3);
  expect(calls.sends[2][0]).toBe(`/api/v1/threads/${SIDE}/messages`);
  await pane.getByRole('button', { name: 'Delete side chat' }).click();
  await page.getByRole('dialog').getByRole('button', { name: 'Delete', exact: true }).click();
  await expect.poll(() => calls.deleted).toBe(1);
  await expect(pane).toHaveCount(0);
  await expect(history).toHaveCount(0);
  await expect(page.locator('textarea')).toHaveValue('Keep this draft');
  expect(new URL(page.url()).pathname).toContain(TH);
});

// The side chat's field follows the main composer's focus contract. The box
// never lights. The /btw Enter that opens the pane finished an action, so the
// field it focuses shows no ring, nor does a click; reaching a side chat again
// from the keyboard is navigation and rings the field.
test('the side chat field rings only for keyboard navigation and never lights its box', async ({ page }) => {
  await prepare(page);
  await page.goto(`/chat/t/${TH}`);
  const composer = page.locator('textarea');
  await composer.fill('/btw What changed?');
  await composer.press('Enter');
  const pane = page.locator('[data-side-chat]');
  await expect(pane.getByText('Only in this side chat.', { exact: true })).toBeVisible();
  await expect.poll(() => sideFieldRing(page)).toBe('quiet');
  const field = pane.getByRole('textbox');
  const box = '[data-side-chat] :has(> textarea)';
  await field.blur();
  const resting = await edgeOn(page, box);
  await field.click();
  expect(await sideFieldRing(page)).toBe('quiet');
  expect(await edgeOn(page, box)).toEqual(resting);

  await page.getByRole('button', { name: 'Close What changed?' }).click();
  await expect(pane).toHaveCount(0);
  await replaySavedSide();
  await reopenByKeyboard(page, 'What changed?');
  await expect(pane.getByText('Replayed side answer.', { exact: true })).toBeVisible();
  await expect.poll(() => sideFieldRing(page)).toBe('ringed');
  expect(await edgeOn(page, box)).toEqual(resting);
});

test('Forward waits for the original side question to be accepted', async ({ page }) => {
  const calls = await prepare(page);
  await configureSSE({ method: 'POST', path: `/api/v1/threads/${SIDE}/messages`, events: [
    { event: 'metadata', data: { thread_id: SIDE, run_id: 'started' }, holdUntil: 'opening' },
    sseEvents.finishStop(),
  ] });
  await configureSSE({ method: 'GET', path: `/api/v1/threads/${SIDE}/messages/replay`, events: [
    { event: 'user_message', data: { thread_id: SIDE, turn_index: 0, content: 'What changed?', metadata: { msg_type: 'agent', workspace_id: WS } } },
    { event: 'message_chunk', data: { thread_id: SIDE, agent: 'model:hist', id: 'lc_run--side', role: 'assistant', content: 'Replayed answer.', content_type: 'text', turn_index: 0 } },
    sseEvents.replayDone(),
  ] });
  await send(page, '/btw What changed?');
  await expect.poll(() => calls.sends.length).toBe(1);
  const pane = page.locator('[data-side-chat]');
  const strip = page.locator('.file-panel-tabstrip');
  try {
    await strip.getByRole('button', { name: 'Back', exact: true }).click();
    await expect(pane).toHaveCount(0);
    await strip.getByRole('button', { name: 'Forward', exact: true }).click();
    await pane.getByRole('textbox').fill('Next question');
    await expect(pane.getByRole('button', { name: 'Send message' })).toBeDisabled();
  } finally {
    await releaseSSE('opening');
  }
  await expect(pane.getByText('Replayed answer.')).toBeVisible();
  await expect(pane.getByRole('textbox')).toHaveValue('Next question');
  expect(calls.sends).toHaveLength(1);
});

test('Delete closes the side chat revisited through Back and Forward while the request runs', async ({ page }) => {
  const calls = await prepare(page);
  await send(page, '/btw What changed?');
  const pane = page.locator('[data-side-chat]');
  await expect(pane.getByText('Only in this side chat.')).toBeVisible();
  const pending = Promise.withResolvers();
  const release = Promise.withResolvers();
  await page.route(`**/threads/${SIDE}`, async (route) => {
    if (route.request().method() === 'DELETE') {
      pending.resolve();
      await release.promise;
    }
    await route.fallback();
  });
  await pane.getByRole('button', { name: 'Delete side chat' }).click();
  const dialog = page.getByRole('dialog');
  await dialog.getByRole('button', { name: 'Delete', exact: true }).click();
  await pending.promise;
  try {
    await dialog.getByRole('button', { name: 'Close', exact: true }).click();
    const strip = page.locator('.file-panel-tabstrip');
    await strip.getByRole('button', { name: 'Back', exact: true }).click();
    await expect(pane).toHaveCount(0);
    await strip.getByRole('button', { name: 'Forward', exact: true }).click();
    await expect(pane.getByRole('textbox')).toBeVisible();
  } finally {
    release.resolve();
  }
  await expect.poll(() => calls.deleted).toBe(1);
  await expect(pane).toHaveCount(0);
});

async function startWithDelayedStop(page) {
  const calls = await prepare(page);
  await configureSSE({ method: 'POST', path: `/api/v1/threads/${SIDE}/messages`, events: [
    { event: 'metadata', data: { thread_id: SIDE, run_id: 'started' } },
    sseEvents.messageChunk('Still working.'),
    { ...sseEvents.finishStop(), holdUntil: 'side-stopped' },
  ].map((event) => ({ ...event, data: { ...event.data, thread_id: SIDE } })) });
  let finish;
  const stopped = new Promise((resolve) => { finish = resolve; });
  await page.route(`**/threads/${SIDE}/cancel*`, async (route) => {
    await stopped;
    await route.fulfill({ json: { cancelled: true, returned_steers: [{ request_key: 'other-tab', content: 'Unread steer' }] } });
  });
  await send(page, '/btw What changed?');
  const pane = page.locator('[data-side-chat]');
  await expect(pane.getByText('Still working.', { exact: true })).toBeVisible();
  return { calls, pane, finish };
}

test('Stop restores a returned steer beside newer side text even after closing the pane', async ({ page }) => {
  const { calls, pane, finish } = await startWithDelayedStop(page);
  await pane.getByRole('textbox').fill('Newer text');
  const cancelled = page.waitForResponse((response) => response.url().includes(`/threads/${SIDE}/cancel`));
  await pane.getByRole('button', { name: 'Stop', exact: true }).click();
  await page.getByRole('button', { name: 'Close What changed?' }).click();
  await expect(pane).toHaveCount(0);
  finish();
  await cancelled;
  await releaseSSE('side-stopped');
  await page.getByRole('button', { name: 'Side chats', exact: true }).click();
  await page.getByRole('button', { name: 'What changed?', exact: true }).click();
  await expect(pane.getByRole('textbox')).toHaveValue('Newer text\n\nUnread steer');
  expect(calls.sends).toHaveLength(1);
});

test('a reopened pane keeps both drafts if a pending follow-up is refused', async ({ page }) => {
  const calls = await prepare(page);
  await send(page, '/btw What changed?');
  const pane = page.locator('[data-side-chat]');
  const input = pane.getByRole('textbox');
  await expect(pane.getByText('Only in this side chat.')).toBeVisible();
  const gate = Promise.withResolvers();
  await page.route(`**/threads/${SIDE}/messages`, async (route) => {
    await gate.promise;
    await route.fulfill({ status: 429, json: { detail: 'Rate limit exceeded. Please try again later.' } });
  }, { times: 1 });
  try {
    await input.fill('First follow-up');
    await sendSide(pane);
    await expect.poll(() => calls.sends.length).toBe(2);
    await input.fill('Next question');
    await page.getByRole('button', { name: 'Close What changed?' }).click();
    await expect(pane).toHaveCount(0);
    await replaySavedSide();
    await page.getByRole('button', { name: 'Side chats', exact: true }).click();
    await page.getByRole('button', { name: 'What changed?', exact: true }).click();
    await expect(pane.getByText('Replayed side answer.')).toBeVisible();
    await expect(input).toHaveValue('Next question');
    await expect(pane.getByRole('button', { name: 'Send message' })).toBeDisabled();
  } finally {
    gate.resolve();
  }
  await expect(input).toHaveValue('Next question\n\nFirst follow-up');
  await sendSide(pane);
  await expect.poll(() => calls.sends.length).toBe(3);
  expect(JSON.parse(calls.sends[2][1]).require_side_chat).toBe(true);
});

test('a late Stop restores steering while the reopened pane sends a follow-up', async ({ page }) => {
  const { calls, pane, finish } = await startWithDelayedStop(page);
  await pane.getByRole('button', { name: 'Stop', exact: true }).click();
  await page.getByRole('button', { name: 'Close What changed?' }).click();
  await expect(pane).toHaveCount(0);
  await releaseSSE('side-stopped');
  await replaySavedSide();
  await page.getByRole('button', { name: 'Side chats', exact: true }).click();
  await page.getByRole('button', { name: 'What changed?', exact: true }).click();
  await configureSSE({ method: 'POST', path: `/api/v1/threads/${SIDE}/messages`, events: [
    { event: 'metadata', data: { run_id: 'next' }, holdUntil: 'follow-up' },
    sseEvents.messageChunk('Next answer.'),
    sseEvents.finishStop(),
  ].map((event) => ({ ...event, data: { ...event.data, thread_id: SIDE } })) });
  const input = pane.getByRole('textbox');
  await input.fill('Next question');
  await sendSide(pane);
  await expect.poll(() => calls.sends.length).toBe(2);
  finish();
  try {
    await expect(input).toHaveValue('Unread steer');
  } finally {
    await releaseSSE('follow-up');
  }
  await expect(pane.getByText('Next answer.')).toBeVisible();
  await expect(input).toHaveValue('Unread steer');
});

test('a late Stop response cannot restore a deleted side chat', async ({ page }) => {
  const { pane, finish } = await startWithDelayedStop(page);
  const cancelled = page.waitForResponse((response) => response.url().includes(`/threads/${SIDE}/cancel`));
  await pane.getByRole('button', { name: 'Stop', exact: true }).click();
  await pane.getByRole('button', { name: 'Delete side chat' }).click();
  await page.getByRole('dialog').getByRole('button', { name: 'Delete', exact: true }).click();
  await expect(pane).toHaveCount(0);
  // Stop queues the receipt rollback on the side thread's Web Lock
  // before returning the text. Wait for that work and its React commit.
  await page.evaluate((name) => {
    const request = navigator.locks.request.bind(navigator.locks);
    navigator.locks.request = async (key, ...args) => {
      const result = await request(key, ...args);
      if (key === name) window.stopProcessed = true;
      return result;
    };
  }, `side-chat:shares:${SIDE}`);
  finish();
  await (await cancelled).finished();
  await page.waitForFunction(() => window.stopProcessed);
  await page.evaluate(() => new Promise((done) => requestAnimationFrame(() => requestAnimationFrame(done))));
  await releaseSSE('side-stopped');
  await expect(page.getByRole('button', { name: 'Side chats', exact: true })).toHaveCount(0);
});

test('editing a returned steer preserves a follow-up refused after the edit', async ({ page }) => {
  const { pane, finish } = await startWithDelayedStop(page);
  const input = pane.getByRole('textbox');
  const refusal = Promise.withResolvers();
  await page.route(`**/threads/${SIDE}/messages`, async (route) => {
    await refusal.promise;
    await route.fulfill({ status: 429, json: { detail: 'Rate limit exceeded. Please try again later.' } });
  }, { times: 1 });
  await pane.getByRole('button', { name: 'Stop', exact: true }).click();
  await releaseSSE('side-stopped');
  await input.fill('Follow-up');
  const sent = page.waitForRequest(`**/threads/${SIDE}/messages`);
  await sendSide(pane);
  await sent;
  finish();
  await expect(input).toHaveValue('Unread steer');
  await input.fill('Edited note');
  refusal.resolve();
  await expect(pane.getByText(/rate limit/i).first()).toBeVisible();
  await expect(input).toHaveValue('Edited note\n\nFollow-up');
});

test('a side reply opens its file from the link and the deliverable card without losing the draft', async ({ page }) => {
  const calls = await prepare(page);
  const path = 'results/report.md';
  let content = '# Side report';
  await mockAPI(page, {
    [`GET /workspaces/${WS}/files`]: { files: [path] },
    [`GET /workspaces/${WS}/files/read`]: (route) => {
      expect(new URL(route.request().url()).searchParams.get('path')).toBe(path);
      return route.fulfill({ json: { workspace_id: WS, path, content, mime: 'text/markdown', truncated: false } });
    },
  });
  await configureSSE({ method: 'POST', path: `/api/v1/threads/${SIDE}/messages`, events: [
    { event: 'metadata', data: { run_id: 'started' } },
    sseEvents.messageChunk(`See [the report](${path}).`), sseEvents.finishStop(), sseEvents.creditUsage(),
  ].map((event) => ({ ...event, data: { ...event.data, thread_id: SIDE } })) });

  await send(page, '/btw What changed?');
  const pane = page.locator('[data-side-chat]');
  const link = pane.locator('a').filter({ hasText: 'the report' });
  const card = pane.getByTestId('turn-files').getByTitle(path);
  await expect(link).toBeVisible();
  await expect(card).toBeVisible();
  await pane.getByRole('textbox').fill('Compare the prior quarter');
  for (const target of [link, card]) {
    await target.click();
    await expect(page.getByRole('heading', { name: 'Side report' })).toBeVisible();
    await page.getByRole('tab', { name: /What changed/ }).click();
    await expect(pane.getByRole('textbox')).toHaveValue('Compare the prior quarter');
  }
  content = '# Updated report';
  await configureSSE({ method: 'POST', path: `/api/v1/threads/${SIDE}/messages`, events: [
    { event: 'metadata', data: { run_id: 'rewrite' } },
    { event: 'artifact', data: { artifact_type: 'file_operation', artifact_id: 'edit', status: 'completed',
      payload: { operation: 'Edit', file_path: path, sandbox_path: `/${path}` } } },
    sseEvents.messageChunk('Report revised.'), sseEvents.finishStop(), sseEvents.creditUsage(),
  ].map((event) => ({ ...event, data: { ...event.data, thread_id: SIDE } })) });
  await sendSide(pane);
  await expect(pane.getByText('Report revised.')).toBeVisible();
  await link.click();
  await expect(page.getByRole('heading', { name: 'Updated report' })).toBeVisible();
  expect(calls.sends).toHaveLength(2);
});

test('a side chat shows its own live task and workflow progress', async ({ page }) => {
  await prepare(page);
  const chunk = sseEvents.messageChunk('Comparing filings.');
  await configureSSE({ method: 'POST', path: `/api/v1/threads/${SIDE}/messages`, events: [
    { event: 'metadata', data: { run_id: 'side-tasks' } },
    sseEvents.toolCalls([
      { name: 'Task', args: { description: 'Read filings', prompt: 'Read filings' }, id: 'read' },
      { name: 'RunWorkflow', args: { workflow: 'briefs' }, id: 'brief' },
    ]),
    sseEvents.finishToolCalls(),
    { event: 'artifact', data: { artifact_type: 'task', tool_call_id: 'read',
      payload: { task_id: 'filings', action: 'spawned', description: 'Read filings', type: 'research' } } },
    { event: 'artifact', data: { artifact_type: 'task', tool_call_id: 'brief',
      payload: { task_id: 'briefs', action: 'workflow', description: 'Run briefs', type: 'workflow' } } },
    { event: 'context_window', data: { agent: 'task:filings', action: 'token_usage', input_tokens: 50, output_tokens: 5 } },
    { ...chunk, data: { ...chunk.data, agent: 'task:filings' } },
    { event: 'workflow_lifecycle', data: { agent: 'task:briefs', phase: 'run_started', name: 'briefs' } },
    { event: 'workflow_lifecycle', data: { agent: 'task:briefs', phase: 'phase', title: 'Compare estimates' } },
    sseEvents.messageChunk('Both underway.'),
    { event: 'error', data: { agent: 'task:filings', error_type: 'credit_stop', error: 'Monthly credit limit reached' },
      holdUntil: 'side-tasks-done' },
    sseEvents.finishStop(),
  ].map((event) => ({ ...event, data: { ...event.data, thread_id: SIDE } })) });
  await send(page, '/btw Check filings');
  const pane = page.locator('[data-side-chat]');
  await expect(pane.getByText('Both underway.')).toBeVisible();
  await expect(pane.getByTestId('subagent-row-detail')).toHaveText('Writing');
  await expect(pane.getByText('Compare estimates', { exact: true })).toBeVisible();
  await releaseSSE('side-tasks-done');
  await expect(pane.getByTestId('subagent-credit-stop-notice')).toContainText('Monthly credit limit reached');
});

for (const state of ['closed', 'open', 'stopped']) {
  test(`a profile write refreshes user and preferences (pane ${state})`, async ({ page }) => {
    await prepare(page);
    const gate = Promise.withResolvers();
    if (state === 'stopped') {
      await page.route(`**/threads/${SIDE}/cancel*`, async (route) => {
        await gate.promise;
        await route.fulfill({ json: { cancelled: true } });
      });
    }
    await configureSSE({ method: 'POST', path: `/api/v1/threads/${SIDE}/messages`, events: [
      { event: 'metadata', data: { run_id: 'profile' } },
      ...(state === 'stopped' ? [sseEvents.workspaceStatus('starting'),
        { ...sseEvents.workspaceStatus('ready'), holdUntil: 'write-profile' }] : [sseEvents.messageChunk('Saving.')]),
      { event: 'artifact', holdUntil: state === 'closed' ? 'write-profile' : undefined,
        data: { artifact_type: 'file_operation', artifact_id: 'profile', status: 'completed',
        payload: { operation: 'Edit', file_path: '.agents/user/profile/user.json' } } },
      sseEvents.messageChunk('Saved.'),
      { ...sseEvents.finishStop(), holdUntil: 'end-profile' },
      sseEvents.creditUsage(),
    ].map((event) => ({ ...event, data: { ...event.data, thread_id: SIDE } })) });
    await send(page, '/btw Save profile');
    const pane = page.locator('[data-side-chat]');
    try {
      if (state === 'stopped') {
        const stop = pane.getByRole('button', { name: 'Stop', exact: true });
        const cancelling = page.waitForRequest((r) => r.url().includes('/cancel'));
        await stop.click();
        await cancelling;
        await expect(stop).toHaveCount(0);
      } else {
        await expect(pane.getByText(state === 'closed' ? 'Saving.' : 'Saving.Saved.', { exact: true })).toBeVisible();
        if (state === 'closed') await page.getByRole('button', { name: 'Close Save profile' }).click();
      }
      const reads = ['/users/me', '/users/me/preferences'].map((path) =>
        page.waitForRequest((r) => r.method() === 'GET' && new URL(r.url()).pathname.endsWith(path)));
      if (state !== 'open') await releaseSSE('write-profile');
      await releaseSSE('end-profile');
      await Promise.all(reads);
    } finally {
      gate.resolve();
    }
  });
}

test('closing during creation keeps the pending question and reuses its fork', async ({ page }) => {
  const { promise, resolve } = Promise.withResolvers();
  const calls = await prepare(page, () => promise);
  await send(page, '/btw What changed?');
  await expect.poll(() => calls.forks).toBe(1);
  const close = page.getByRole('button', { name: 'Close What changed?' });
  await close.click();
  await expect(close).toHaveCount(0);
  resolve();
  // The pane the /btw opened is gone, so this reopen is navigation and rings.
  await reopenByKeyboard(page, 'What changed?');
  await expect(page.getByText('Only in this side chat.', { exact: true })).toBeVisible();
  await expect.poll(() => sideFieldRing(page)).toBe('ringed');
  expect(calls.forks).toBe(1);
  expect(calls.sends).toHaveLength(1);
  expect(calls.sends[0][1]).toContain('What changed?');
  expect(JSON.parse(calls.sends[0][1]).require_side_chat).toBe(true);
});

test('selecting /btw without a question opens an unsent side composer', async ({ page }) => {
  const calls = await prepare(page);
  await page.goto(`/chat/t/${TH}`);
  const history = page.getByRole('button', { name: 'Side chats', exact: true });
  await expect(page.locator('textarea')).toBeVisible({ timeout: 15000 });
  await expect(history).toHaveCount(0);
  await page.locator('textarea').fill('/btw');
  await page.locator('.slash-cmd-name', { hasText: '/btw' }).click();
  await page.locator('textarea').press('Enter');
  await expect(page.locator('[data-side-chat]').getByRole('textbox')).toBeFocused();
  expect(calls.forks).toBe(1);
  expect(calls.sends).toHaveLength(0);
  await expect(history).toHaveCount(0);
  const pane = page.locator('[data-side-chat]');
  await pane.getByRole('textbox').fill('What changed?');
  await sendSide(pane);
  await expect(pane.getByText('Only in this side chat.')).toBeVisible();
  await expect(history).toBeVisible();
  await replaySavedSide();
  await page.reload();
  await history.click();
  await page.getByRole('button', { name: 'What changed?', exact: true }).click();
  await expect(pane.getByText('What changed?', { exact: true })).toBeVisible();
  await expect(pane.getByText('Replayed side answer.')).toBeVisible();
  expect(calls.sends).toHaveLength(1);
});

async function stageReport(page) {
  const id = 'c0000001-0000-4000-8000-000000000002';
  await mockAPI(page, {
    'POST /attachments': { attachment_id: id, mode: 'relay', max_bytes: 1000 },
    [`DELETE /attachments/${id}`]: {},
    [`POST /attachments/${id}/content`]: { attachment_id: id, state: 'ready', name: 'report.txt', size: 4, mime_type: 'text/plain' },
  });
  await page.goto(`/chat/t/${TH}`);
  const parent = page.locator('textarea').first();
  await expect(parent).toBeVisible({ timeout: 15000 });
  const ready = page.waitForResponse((r) => r.url().endsWith(`/attachments/${id}/content`));
  await page.locator('input[type="file"]').first().setInputFiles({
    name: 'report.txt', mimeType: 'text/plain', buffer: Buffer.from('data'),
  });
  await ready;
  await expect(page.getByRole('group', { name: 'report.txt', exact: true })).toHaveAttribute('data-status', 'ready');
  return { id, parent };
}

for (const bare of [true, false]) {
  test(`a ready file stays with the intended question (bare /btw: ${bare})`, async ({ page }) => {
    const calls = await prepare(page);
    const { id, parent } = await stageReport(page);
    await parent.fill(bare ? '/btw ' : '/btw Check the report');
    await parent.press('Enter');
    const pane = page.locator('[data-side-chat]');
    if (bare) {
      await expect(pane.getByRole('textbox')).toBeFocused();
      await expect(page.getByText('report.txt', { exact: true })).toBeVisible();
      await pane.getByRole('textbox').fill('Independent question');
      await sendSide(pane);
    }
    await expect(pane.getByText('Only in this side chat.')).toBeVisible();
    expect(calls.sends[0][1].includes(id)).toBe(!bare);
    if (bare) {
      await parent.fill('Check the report here');
      await parent.press('Enter');
      await expect.poll(() => calls.sends[1]?.[1]).toContain(id);
      expect(calls.sends[1][0]).toBe(`/api/v1/threads/${TH}/messages`);
    }
  });
}

test('a refused first question can be retried beside newer typing after reopening', async ({ page }) => {
  const calls = await prepare(page);
  const { id, parent } = await stageReport(page);
  const refusal = Promise.withResolvers();
  await page.route(`**/threads/${SIDE}/messages`, async (route) => {
    await refusal.promise;
    await route.fulfill({ status: 429, json: { detail: 'Rate limit exceeded. Please try again later.' } });
  }, { times: 1 });
  await parent.fill('/btw Read the report');
  await parent.press('Enter');
  const pane = page.locator('[data-side-chat]');
  const input = pane.getByRole('textbox');
  await expect.poll(() => calls.sends.length).toBe(1);
  await input.fill('Next question');
  refusal.resolve();
  const retry = pane.getByRole('button', { name: 'Retry', exact: true });
  await expect(retry).toBeVisible();
  await page.getByRole('button', { name: 'Close Read the report' }).click();
  await page.getByRole('button', { name: 'Side chats', exact: true }).click();
  await page.getByRole('button', { name: 'Read the report', exact: true }).click();
  await expect(input).toHaveValue('Next question');
  await retry.click();
  await expect(pane.getByText('Only in this side chat.')).toBeVisible();
  await expect(input).toHaveValue('Next question');
  expect(calls.sends).toHaveLength(2);
  expect(calls.sends[1][1]).toContain('Read the report');
  expect(calls.sends[1][1]).toContain(id);
});

for (const remove of [false, true]) {
  test(`a refused side opener shows its file for retry or removal (remove: ${remove})`, async ({ page }) => {
    const calls = await prepare(page);
    const { id, parent } = await stageReport(page);
    await page.route(`**/threads/${SIDE}/messages`, (route) =>
      route.fulfill({ status: 429, json: { detail: 'Rate limit exceeded. Please try again later.' } }), { times: 1 });
    await parent.fill('/btw Read the report');
    await parent.press('Enter');
    const pane = page.locator('[data-side-chat]');
    const input = pane.getByRole('textbox');
    await expect(input).toHaveValue('Read the report');
    const button = pane.getByRole('button', { name: 'Remove report.txt' });
    await expect(button).toBeVisible();
    if (remove) {
      await button.click();
      await expect(button).toHaveCount(0);
      await input.fill('Check something else');
    }
    await sendSide(pane);
    await expect(pane.getByText('Only in this side chat.')).toBeVisible();
    expect(calls.sends[0][1]).toContain(id);
    expect(calls.sends[1][1].includes(id)).toBe(!remove);
  });
}

test('Stop gives the parent its unread text while the bookmark lock is still held', async ({ page }) => {
  await prepare(page);
  await configureSSE({
    method: 'POST', path: `/api/v1/threads/${TH}/messages`,
    events: [sseEvents.messageChunk('Reading.'), { ...sseEvents.finishStop(), holdUntil: 'parent-stopped' }],
  });
  await page.route(`**/threads/${TH}/cancel*`, (route) => route.fulfill({
    json: { cancelled: true, returned_steers: [{ request_key: 'other-tab', content: 'Unread note' }] },
  }));
  await send(page, 'Analyze the quarter');
  await expect(page.getByText('Reading.', { exact: true })).toBeVisible();
  const name = `side-chat:shares:${TH}`;
  await page.evaluate((name) => new Promise((ready) => {
    void navigator.locks.request(name, () => new Promise((release) => {
      window.finishShare = release;
      ready();
    }));
  }), name);
  try {
    await page.getByRole('button', { name: 'Stop', exact: true }).click();
    await expect(page.locator('textarea')).toHaveValue('Unread note');
    await expect.poll(() => page.evaluate(async (name) =>
      (await navigator.locks.query()).pending.some((item) => item.name === name), name)).toBe(true);
  } finally {
    await page.evaluate(() => window.finishShare());
    await releaseSSE('parent-stopped');
  }
});

test('a side chat can start while the main reply keeps streaming', async ({ page }) => {
  const calls = await prepare(page);
  await configureSSE({
    method: 'POST', path: `/api/v1/threads/${TH}/messages`,
    events: [
      sseEvents.messageChunk('Reading the filings.'),
      { ...sseEvents.messageChunk(' Found two.'), holdUntil: 'side-started' },
      sseEvents.finishStop(),
    ],
  });
  await send(page, 'Analyze the quarter');
  await expect(page.getByText('Reading the filings.', { exact: true })).toBeVisible();
  await page.locator('textarea').fill('/side Which filings?');
  await page.getByRole('button', { name: 'Send message', exact: true }).click();
  const pane = page.locator('[data-side-chat]');
  await expect(pane.getByText('Only in this side chat.', { exact: true })).toBeVisible();
  expect(calls.sends[1][1]).toContain('Reading the filings.');
  expect(calls.sends[1][1]).toContain('Analyze the quarter');
  expect(calls.sends).toHaveLength(2);
  await releaseSSE('side-started');
  await expect(page.getByText('Reading the filings. Found two.', { exact: true })).toBeVisible();
  await pane.getByRole('textbox').fill('Unsent follow-up');
  await page.getByRole('button', { name: 'New tab', exact: true }).click();
  await page.getByRole('tab', { name: /Which filings/ }).click();
  await expect(pane.getByRole('textbox')).toHaveValue('Unsent follow-up');
  expect(calls.forks).toBe(1);
  expect(calls.deleted).toBe(0);
});

test('Add to chat updates one removable draft attachment and advances only after send', async ({ page }) => {
  const calls = await prepare(page);
  const bookmarks = [];
  let latest = 1;
  let hold;
  await mockAPI(page, {
    [`POST /threads/${TH}/side-chats/${SIDE}/context`]: async (route) => {
      const after = new URL(route.request().url()).searchParams.get('after');
      bookmarks.push(after);
      if (hold) await hold;
      if (after === 'third') return route.fulfill({ json: { kind: 'no_new_turns' } });
      return route.fulfill({ json: {
        kind: 'reference', more: latest === 2, from_turn: after === 'second' ? 3 : 1, to_turn: latest,
        bookmark: after === 'second' ? 'third' : latest === 1 ? 'first' : 'second',
      } });
    },
  });
  await configureSSE({ method: 'POST', path: `/api/v1/threads/${TH}/messages`, events: [
    { event: 'metadata', data: { thread_id: TH, run_id: 'accepted' } },
    sseEvents.messageChunk('I read the side chat.'), sseEvents.finishStop(), sseEvents.creditUsage(),
  ] });
  await send(page, '/btw What changed?');
  const pane = page.locator('[data-side-chat]');
  const add = pane.getByRole('button', { name: 'Add to chat' });
  const composer = page.locator('textarea').first();
  await expect(pane.getByText('Only in this side chat.')).toBeVisible();
  await composer.fill('Use this in the report');
  await add.click();
  const chip = page.locator('.composer-quote-chip').filter({ has: page.locator('.composer-quote-remove') });
  await expect(chip).toHaveText(/What changed.*Turn 1/);
  await expect(composer).toHaveValue('Use this in the report');
  await chip.hover();
  await chip.getByRole('button').click();
  await expect(chip).toHaveCount(0);
  await add.click();
  await expect(chip).toHaveCount(1);
  latest = 2;
  await add.click();
  await expect(chip).toHaveText(/Turns 1–2/);
  await expect(page.getByText(/Add to chat again for the rest/).first()).toBeVisible();
  expect(bookmarks).toEqual([null, null, null]);
  // The parent accepts the draft while the next range is being prepared.
  let release;
  hold = new Promise((resolve) => { release = resolve; });
  await add.click();
  await expect.poll(() => bookmarks.length).toBe(4);
  expect(calls.sends).toHaveLength(1);
  await composer.press('Enter');
  await expect(page.getByText('I read the side chat.', { exact: true })).toBeVisible();
  expect(calls.sends[1][0]).toBe(`/api/v1/threads/${TH}/messages`);
  expect(calls.sends[1][1]).toContain(`la threads output ${SIDE} --from-turn 1 --to-turn 2 --through second`);
  expect(calls.sends[1][1]).toContain('Use this in the report');
  latest = 3;
  release();
  await expect(chip).toHaveText(/Turn 3/);
  expect(bookmarks.at(-1)).toBe('second');
  await expect(page.getByRole('button', { name: 'What changed? · Turns 1–2', exact: true })).toBeVisible();
  await composer.fill('Include the rest');
  await composer.press('Enter');
  await expect(page.getByRole('button', { name: 'What changed? · Turn 3', exact: true })).toBeVisible();
  await expect(page.getByText('I read the side chat.', { exact: true })).toHaveCount(2);
  expect(calls.sends[2][1]).toContain(`la threads output ${SIDE} --from-turn 3 --to-turn 3 --through third`);
  await add.click();
  await expect(pane.getByText(/already been shared/)).toBeVisible();
  expect(bookmarks.at(-1)).toBe('third');
});

for (const running of [true, false]) {
  test(`Stop restores a chip before the share POST replies (running: ${running})`, async ({ page }) => {
    const calls = await prepare(page);
    await mockAPI(page, {
      [`POST /threads/${TH}/side-chats/${SIDE}/context`]: {
        kind: 'reference', more: false, from_turn: 1, to_turn: 1, bookmark: 'first',
      },
    });
    await configureSSE({ method: 'POST', path: `/api/v1/threads/${TH}/messages`, events: [
      sseEvents.messageChunk('Reading.'), { ...sseEvents.finishStop(), holdUntil: 'end-parent' },
    ] });
    if (running) {
      await send(page, 'Analyze the quarter');
      await expect(page.getByText('Reading.', { exact: true })).toBeVisible();
      await page.locator('textarea').fill('/btw Explain');
      await page.locator('textarea').press('Enter');
    } else await send(page, '/btw Explain');
    const pane = page.locator('[data-side-chat]');
    await expect(pane.getByText('Only in this side chat.')).toBeVisible();
    await pane.getByRole('button', { name: 'Add to chat' }).click();
    const chip = page.locator('.composer-quote-chip').filter({ has: page.locator('.composer-quote-remove') });
    await expect(chip).toHaveText(/Turn 1/);
    const held = Promise.withResolvers();
    await page.route(`**/threads/${TH}/messages`, async (route) => {
      await held.promise;
      await route.abort();
    });
    await page.route(`**/threads/${TH}/cancel*`, (route) => {
      const { request_key } = JSON.parse(calls.sends.at(-1)[1]);
      return route.fulfill({ json: { cancelled: true, returned_steers: [{ request_key, content: 'wire text' }] } });
    });
    try {
      const parent = page.locator('textarea').first();
      await parent.fill('Include this');
      await parent.press('Enter');
      await expect.poll(() => calls.sends.length).toBe(running ? 3 : 2);
      await expect(chip).toHaveCount(0);
      await page.getByRole('button', { name: 'Stop', exact: true }).click();
      await expect(parent).toHaveValue('Include this');
      await expect(chip).toHaveText(/Turn 1/);
    } finally {
      held.resolve();
      if (running) await releaseSSE('end-parent');
    }
  });
}

for (const missing of [true, false]) {
  test(`Add reconciles a lost steering response (missing: ${missing})`, async ({ page }) => {
    const calls = await prepare(page);
    const checked = [];
    await mockAPI(page, {
      [`POST /threads/${TH}/missing-shares`]: (route) => {
        const { share_keys } = route.request().postDataJSON();
        checked.push(share_keys);
        return route.fulfill({ json: missing ? share_keys : [] });
      },
      [`POST /threads/${TH}/side-chats/${SIDE}/context`]: (route) => {
        const after = new URL(route.request().url()).searchParams.get('after');
        const turn = after ? 2 : 1;
        return route.fulfill({ json: {
          kind: 'reference', more: false, from_turn: turn, to_turn: turn, bookmark: after ? 'second' : 'first',
        } });
      },
    });
    await configureSSE({ method: 'POST', path: `/api/v1/threads/${TH}/messages`, events: [
      sseEvents.messageChunk('Reading.'), { ...sseEvents.finishStop(), holdUntil: 'finish-parent' },
    ] });
    await send(page, 'Analyze the quarter');
    await expect(page.getByText('Reading.', { exact: true })).toBeVisible();
    const parent = page.locator('textarea').first();
    await parent.fill('/btw Explain');
    await parent.press('Enter');
    const pane = page.locator('[data-side-chat]');
    await expect(pane.getByText('Only in this side chat.')).toBeVisible();
    const add = pane.getByRole('button', { name: 'Add to chat' });
    const chip = page.locator('.composer-quote-chip').filter({ has: page.locator('.composer-quote-remove') });
    await add.click();
    await expect(chip).toHaveText(/Turn 1/);
    await page.route(`**/threads/${TH}/messages`, (route) => route.abort(), { times: 1 });
    await parent.fill('Include this');
    await parent.press('Enter');
    await expect.poll(() => calls.sends.length).toBe(3);
    await expect(chip).toHaveCount(0);
    await add.click();
    await expect(chip).toHaveText(missing ? /Turn 1/ : /Turn 2/);
    expect(checked).toEqual([[JSON.parse(calls.sends[2][1]).request_key]]);
    await releaseSSE('finish-parent');
  });
}

test('Add waits for an earlier parent share to be admitted before selecting more turns', async ({ page }) => {
  const calls = await prepare(page);
  const bookmarks = [];
  const beforeAdmission = [];
  let released = false;
  await mockAPI(page, {
    [`POST /threads/${TH}/side-chats/${SIDE}/context`]: (route) => {
      const after = new URL(route.request().url()).searchParams.get('after');
      bookmarks.push(after);
      beforeAdmission.push(!released);
      const turn = after ? 2 : 1;
      return route.fulfill({ json: {
        kind: 'reference', more: false, from_turn: turn, to_turn: turn, bookmark: after ? 'second' : 'first',
      } });
    },
  });
  await configureSSE({ method: 'POST', path: `/api/v1/threads/${TH}/messages`, events: [
    { event: 'metadata', data: { thread_id: TH, run_id: 'accepted', turn_index: 1 }, holdUntil: 'admit' },
    { ...sseEvents.finishStop(), holdUntil: 'finish' },
  ] });
  await send(page, '/btw What changed?');
  const pane = page.locator('[data-side-chat]');
  await expect(pane.getByText('Only in this side chat.')).toBeVisible();
  const add = pane.getByRole('button', { name: 'Add to chat' });
  const chip = page.locator('.composer-quote-chip').filter({ has: page.locator('.composer-quote-remove') });
  await add.click();
  await expect(chip).toHaveText(/Turn 1/);
  const parent = page.locator('textarea').first();
  await parent.fill('Include this');
  await parent.press('Enter');
  await expect.poll(() => calls.sends.length).toBe(2);
  await expect(chip).toHaveCount(0);
  await add.click();
  await expect(add).toBeDisabled();
  released = true;
  await releaseSSE('admit');
  await expect(chip).toHaveText([/Turn 2/]);
  expect(bookmarks).toEqual([null, 'first']);
  expect(beforeAdmission).toEqual([true, false]);
  await releaseSSE('finish');
});

for (const kind of ['reference', 'quote']) {
  test(`deleting a side chat preserves parent text and only self-contained quotes (${kind})`, async ({ page }) => {
    await prepare(page);
    await mockAPI(page, {
      [`POST /threads/${TH}/side-chats/${SIDE}/context`]: {
        kind, more: false, from_turn: 1, to_turn: 1, bookmark: 'first', text: 'Saved quote',
      },
    });
    await send(page, '/btw What changed?');
    const pane = page.locator('[data-side-chat]');
    await expect(pane.getByText('Only in this side chat.')).toBeVisible();
    await page.locator('textarea').first().fill('Keep my question');
    await pane.getByRole('button', { name: 'Add to chat' }).click();
    const chip = page.locator('.composer-quote-chip').filter({ has: page.locator('.composer-quote-remove') });
    await expect(chip).toHaveText(/Turn 1/);
    await pane.getByRole('button', { name: 'Delete side chat' }).click();
    await page.getByRole('dialog').getByRole('button', { name: 'Delete', exact: true }).click();
    await expect(pane).toHaveCount(0);
    await expect(page.locator('textarea')).toHaveValue('Keep my question');
    await expect(chip).toHaveCount(kind === 'quote' ? 1 : 0);
  });
}

test('two tabs accepting shares merge their receipts under the parent lock', async ({ page }) => {
  await prepare(page);
  await mockAPI(page, {
    [`POST /threads/${TH}/side-chats/${SIDE}/context`]: {
      kind: 'reference', more: false, from_turn: 1, to_turn: 1, bookmark: 'short',
    },
  });
  await configureSSE({ method: 'POST', path: `/api/v1/threads/${TH}/messages`, events: [
    { event: 'metadata', data: { thread_id: TH, run_id: 'accepted' } },
    sseEvents.messageChunk('Received it.'), sseEvents.finishStop(),
  ] });
  await send(page, '/btw What changed?');
  const pane = page.locator('[data-side-chat]');
  await expect(pane.getByText('Only in this side chat.')).toBeVisible();
  const composer = page.locator('textarea').first();
  await composer.fill('Use the selection');
  await pane.getByRole('button', { name: 'Add to chat' }).click();
  await expect(page.locator('.composer-quote-chip')).toHaveText(/What changed.*Turn 1/);

  // Hold the other tab's transaction open until the first tab has both
  // sent the question and heard its receipt. Its write must merge both.
  const other = await page.context().newPage();
  await other.route('**/other-tab', (route) => route.fulfill({ contentType: 'text/html', body: 'Other tab' }));
  await other.goto('/other-tab');
  const name = `side-chat:shares:${TH}`;
  await other.evaluate((name) => new Promise((ready) => {
    void navigator.locks.request(name, () => new Promise((release) => {
      window.finishShare = release;
      ready();
    }));
  }), name);
  await page.clock.install();
  await pane.getByRole('button', { name: 'Add to chat' }).click();
  await page.clock.fastForward(31_000);
  await expect(pane.getByText(/Couldn’t attach/)).toBeVisible();
  await composer.press('Enter');
  await expect(page.getByText('Received it.', { exact: true })).toBeVisible();
  await expect.poll(() => other.evaluate(async (name) =>
    (await navigator.locks.query()).pending.filter((item) => item.name === name).length, name)).toBeGreaterThan(0);
  await other.evaluate(({ name, side }) => {
    const storageKey = Object.keys(localStorage).find((k) => k.endsWith(name));
    if (storageKey) throw new Error('Bookmark changed while another tab held the lock');
    const scope = Object.keys(localStorage).find((k) => k.startsWith('user:')).split(':').slice(0, 2).join(':');
    localStorage.setItem(`${scope}:${name}`, JSON.stringify({
      [side]: { branch: 0, receipts: [{ parentTurn: 2, turn: 3, steer: false, after: 'long' }] },
    }));
    window.finishShare();
  }, { name, side: SIDE });
  await expect.poll(() => page.evaluate(({ name, side }) => {
    const storageKey = Object.keys(localStorage).find((k) => k.endsWith(name));
    const stored = storageKey && localStorage.getItem(storageKey);
    return stored ? JSON.parse(stored)[side]?.receipts.map((r) => r.after) : [];
  }, { name, side: SIDE })).toEqual(['short', 'long']);
  await other.close();
});

for (const kind of ['steer', 'question', 'question with full storage']) {
  test(`Add to chat restores a selection when an edited parent no longer has the ${kind}`, async ({ page }) => {
    const calls = await prepare(page);
    const requests = [];
    await mockAPI(page, {
      [`POST /threads/${TH}/side-chats/${SIDE}/context`]: async (route) => {
        const params = new URL(route.request().url()).searchParams;
        const keys = route.request().postDataJSON().share_keys;
        requests.push([params.get('after'), keys[0] ?? null]);
        if (params.has('after')) return route.fulfill({ json: { kind: 'not_shared', missing: keys } });
        return route.fulfill({ json: {
          kind: 'reference', more: false, from_turn: 1, to_turn: 1, bookmark: 'first',
        } });
      },
    });
    await configureSSE({ method: 'POST', path: `/api/v1/threads/${TH}/messages`, events: [
      kind === 'steer'
        ? { event: 'steering_accepted', data: { thread_id: TH, position: 1, turn_index: 3 } }
        : { event: 'metadata', data: { thread_id: TH, run_id: 'ordinary', turn_index: 3 } },
      sseEvents.finishStop(),
    ] });
    await send(page, '/btw What changed?');
    const pane = page.locator('[data-side-chat]');
    await expect(pane.getByText('Only in this side chat.')).toBeVisible();
    const add = pane.getByRole('button', { name: 'Add to chat' });
    const chip = page.locator('.composer-quote-chip').filter({ has: page.locator('.composer-quote-remove') });
    await add.click();
    await expect(chip).toHaveText(/Turn 1/);
    const composer = page.locator('textarea').first();
    await composer.fill('Include the aside');
    await composer.press('Enter');
    await expect(page.getByRole('button', { name: 'What changed? · Turn 1', exact: true })).toBeVisible();
    // The optimistic bubble precedes the server receipt.
    await page.waitForFunction((key) => Object.keys(localStorage).some((k) =>
      k.endsWith(key) && localStorage.getItem(k).includes('"after":"first"')), `side-chat:shares:${TH}`);
    if (kind === 'question with full storage') {
      await page.evaluate(() => {
        const save = Storage.prototype.setItem;
        Storage.prototype.setItem = function (key, value) {
          if (key.includes('side-chat:shares:')) throw new DOMException('Full', 'QuotaExceededError');
          save.call(this, key, value);
        };
      });
    }
    await add.click();
    const key = JSON.parse(calls.sends[1][1]).request_key;
    await expect.poll(() => requests).toEqual([[null, null], ['first', key], [null, null]]);
    await expect(chip).toHaveText(/Turn 1/);
  });
}

test('mobile Add to chat reveals the parent draft with quoted shared-workspace messages', async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  const calls = await prepare(page);
  await mockAPI(page, {
    [`POST /threads/${TH}/side-chats/${SIDE}/context`]: {
      kind: 'quote', more: true, from_turn: 1, to_turn: 1, bookmark: 'first', text: 'Turn 1\nuser: What changed?\nassistant: Only in this side chat.',
    },
  });
  await send(page, '/btw What changed?');
  const pane = page.locator('[data-side-chat]');
  await expect(pane.getByText('Only in this side chat.')).toBeVisible();
  await pane.getByRole('textbox').fill('Save this side draft');
  await pane.getByRole('button', { name: 'Add to chat' }).click();
  await expect(pane).not.toBeVisible();
  await expect(page.locator('.composer-quote-chip')).toHaveText(/What changed.*Turn 1/);
  await expect(page.getByText(/Anyone who can read the main chat/).first()).toBeVisible();
  await expect(page.getByText(/Add to chat again for the rest/).first()).toBeVisible();
  // Adding context focuses the message box a moment later, and focus moving
  // there closes a menu opened before it.
  await expect(page.getByRole('textbox', { name: 'Message to the agent' })).toBeFocused();
  await page.getByRole('button', { name: 'Side chats', exact: true }).click();
  await page.getByRole('button', { name: 'What changed?', exact: true }).click();
  await expect(pane.getByRole('textbox')).toHaveValue('Save this side draft');
  expect(calls.sends).toHaveLength(1);
});

test('a shared parent receives only the quoted exchange when the user sends', async ({ page }) => {
  const calls = await prepare(page);
  await mockAPI(page, {
    [`POST /threads/${TH}/side-chats/${SIDE}/context`]: {
      kind: 'quote', more: false, from_turn: 1, to_turn: 1, bookmark: 'first', text: 'Turn 1\nuser: What changed?\nassistant: Only in this side chat.',
    },
  });
  await configureSSE({
    method: 'GET', path: `/api/v1/threads/${TH}/messages/replay`,
    events: [sseEvents.userMessage('Summarize the quarterly report.'), sseEvents.messageChunk('Revenue grew across both segments. The comparison uses revised figures for last year.'), sseEvents.finishStop(), sseEvents.replayDone()],
  });
  await configureSSE({
    method: 'POST', path: `/api/v1/threads/${TH}/messages`,
    events: [sseEvents.messageChunk('Done.', 'text', 1), sseEvents.finishStop(1)],
  });
  await send(page, '/btw What changed?');
  const pane = page.locator('[data-side-chat]');
  await expect(pane.getByText('Only in this side chat.')).toBeVisible();
  const composer = page.locator('textarea').first();
  await composer.fill('Use this in the report');
  await pane.getByRole('button', { name: 'Add to chat' }).click();
  await expect(page.locator('.composer-quote-chip')).toHaveText(/What changed.*Turn 1/);
  expect(calls.sends).toHaveLength(1);
  await composer.press('Enter');
  await expect.poll(() => calls.sends.length).toBe(2);
  expect(calls.sends[1][0]).toBe(`/api/v1/threads/${TH}/messages`);
  expect(calls.sends[1][1]).toContain('Only in this side chat.');
  expect(calls.sends[1][1]).not.toContain(SIDE);
  expect(calls.sends[1][1]).not.toContain('la threads output');
});

test('reopening a side chat pages in older turns above the newest page', async ({ page }) => {
  await prepare(page);
  await send(page, '/btw What changed?');
  const pane = page.locator('[data-side-chat]');
  await expect(pane.getByText('Only in this side chat.')).toBeVisible();
  await page.getByRole('button', { name: 'Close What changed?' }).click();
  await expect(pane).toHaveCount(0);
  const path = `/api/v1/threads/${SIDE}/messages/replay`;
  const historyPage = (turn, text) => [
    { event: 'history_page', data: { first_turn_index: turn, has_more: turn > 0 } },
    { event: 'user_message', data: { thread_id: SIDE, turn_index: turn, content: text, metadata: { msg_type: 'agent', workspace_id: WS } } },
    { event: 'message_chunk', data: { thread_id: SIDE, turn_index: turn, agent: 'model:hist', id: `lc_run--${turn}`, role: 'assistant', content_type: 'text', content: `Answer ${turn}` } },
    { ...sseEvents.replayDone(), ...(turn ? { holdUntil: 'older-ready' } : {}) },
  ];
  await configureSSE({ method: 'GET', path, events: historyPage(1, 'Newest question') });
  const opened = page.waitForResponse((response) => response.url().includes(path));
  await page.getByRole('button', { name: 'Side chats', exact: true }).click();
  await page.getByRole('button', { name: 'What changed?', exact: true }).click();
  await opened;
  await configureSSE({ method: 'GET', path, events: historyPage(0, 'Older question') });
  const older = page.waitForRequest((request) => new URL(request.url()).pathname === path);
  await releaseSSE('older-ready');
  expect(new URL((await older).url()).searchParams.get('before_turn')).toBe('1');
  await expect(pane.getByText(/^(Older|Newest) question$/)).toHaveText(['Older question', 'Newest question']);
  await expect(pane.getByText('Newest question', { exact: true })).toBeVisible();
  await expect(pane.getByText('Older question', { exact: true })).toBeVisible();
});

test('a side chat can answer its own question when another member opened the parent turn', async ({ page }) => {
  const calls = await prepare(page);
  const me = { ...defaultResponses['GET /users/me'], organization: { id: 'org', name: 'Research team' } };
  const other = { user_id: 'peer', name: 'Dana Lee' };
  await mockAPI(page, {
    'GET /users/me': me,
    'GET /features': { features: [{ key: 'shared_workspaces', enabled: true }] },
    'GET /shared-workspaces': {
      workspaces: [{ workspace: sampleWorkspace(), shared: { role: 'member', sharing: 'members' } }],
    },
    [`GET /workspaces/${WS}/members`]: { members: [me, other] },
  });
  const opener = sseEvents.userMessage('Report on revenue.');
  opener.data.sender = other;
  await configureSSE({
    method: 'GET', path: `/api/v1/threads/${TH}/messages/replay`,
    events: [opener, sseEvents.messageChunk('Revenue grew.'), sseEvents.finishStop(), sseEvents.replayDone()],
  });
  const path = `/api/v1/threads/${SIDE}/messages`;
  const question = sseEvents.askUserInterrupt('pause', 'period', 'Which period?', ['Quarter', 'Year']);
  await configureSSE({
    method: 'POST', path,
    events: [
      { event: 'metadata', data: { thread_id: SIDE, turn_index: 0, run_id: 'started', sender: me } },
      { ...question, data: { ...question.data, thread_id: SIDE, turn_index: 0 } },
    ],
  });
  await send(page, '/btw What changed?');
  await expect(page.locator('[data-sender="theirs"]').getByText('Report on revenue.')).toBeVisible();
  const pane = page.locator('[data-side-chat]');
  const answer = pane.getByRole('button', { name: 'Quarter' });
  await expect(answer).toBeEnabled();
  await configureSSE({
    method: 'POST', path,
    events: [sseEvents.messageChunk('Quarterly revenue rose.'), sseEvents.finishStop()]
      .map((event) => ({ ...event, data: { ...event.data, thread_id: SIDE } })),
  });
  await answer.click();
  await expect(pane.getByText('Quarterly revenue rose.')).toBeVisible();
  expect(calls.sends[1][0]).toBe(path);
  expect(JSON.parse(calls.sends[1][1]).hitl_response).toBeTruthy();
});

test.describe('side chat touch controls', () => {
  test.use({ hasTouch: true, viewport: { width: 390, height: 844 } });

  test('small buttons accept taps beyond the icon without covering a neighbor', async ({ page }) => {
    await prepare(page);
    await send(page, '/btw What changed?');
    const pane = page.locator('[data-side-chat]');
    await expect(pane.getByText('Only in this side chat.')).toBeVisible();
    await pane.getByRole('textbox').fill('Why?');
    for (const name of ['Send message', 'Add to chat', 'Delete side chat']) {
      const button = pane.getByRole('button', { name, exact: true });
      await expect(button).toBeEnabled();
      await expect.poll(() => button.evaluate((el) => {
        const { x, y, width, height } = el.getBoundingClientRect();
        return [[0, -21], [0, 21], [-21, 0], [21, 0]].every(([dx, dy]) =>
          el.contains(document.elementFromPoint(x + width / 2 + dx, y + height / 2 + dy)));
      }), { message: name }).toBe(true);
    }
  });
});

test('a selected parent action cannot override a leading /btw', async ({ page }) => {
  const calls = await prepare(page);
  await page.goto(`/chat/t/${TH}`);
  const input = page.locator('textarea').first();
  await input.fill('/btw /comp');
  await page.locator('.slash-cmd-name', { hasText: '/compact' }).click();
  await input.press('Enter');
  await expect(page.locator('[data-side-chat]').getByRole('textbox')).toBeVisible();
  expect(calls.forks).toBe(1);
});

test('reopening a dropped opener waits for a manual retry with the same key', async ({ page }) => {
  const calls = await prepare(page);
  await page.route(`**/threads/${SIDE}/messages`, (route) => route.abort(), { times: 1 });
  await send(page, '/btw What changed?');
  const pane = page.locator('[data-side-chat]');
  await expect(pane.getByRole('button', { name: /retry/i }).first()).toBeVisible();
  await page.getByRole('button', { name: 'Close What changed?' }).click();
  await page.getByRole('button', { name: 'Side chats', exact: true }).click();
  await page.getByRole('button', { name: 'What changed?', exact: true }).click();
  await expect(pane.getByRole('textbox')).toHaveValue('What changed?');
  expect(calls.sends).toHaveLength(1);
  await sendSide(pane);
  await expect(pane.getByText('Only in this side chat.')).toBeVisible();
  const key = JSON.parse(calls.sends[0][1]).request_key;
  expect(key).toBeTruthy();
  expect(JSON.parse(calls.sends[1][1]).request_key).toBe(key);
});

test('retry replaces a dropped opener and a dropped follow-up survives closing', async ({ page }) => {
  const calls = await prepare(page);
  const endpoint = `**/threads/${SIDE}/messages`;
  await page.route(endpoint, (route) => route.abort(), { times: 1 });
  await send(page, '/btw What changed?');
  const pane = page.locator('[data-side-chat]');
  const retry = pane.getByRole('button', { name: /retry/i }).first();
  await retry.click();
  await expect(pane.getByText('Only in this side chat.')).toBeVisible();
  await expect(pane.getByText('What changed?', { exact: true })).toHaveCount(1);
  await expect(retry).toHaveCount(0);
  const key = (index) => JSON.parse(calls.sends[index][1]).request_key;
  expect(key(0)).toBeTruthy();
  expect(key(1)).toBe(key(0));
  await page.route(endpoint, (route) => route.abort(), { times: 1 });
  const input = pane.getByRole('textbox');
  await input.fill('What else?');
  await sendSide(pane);
  await expect(retry).toBeVisible();
  await page.getByRole('button', { name: 'Close What changed?' }).click();
  await page.getByRole('button', { name: 'Side chats', exact: true }).click();
  await page.getByRole('button', { name: 'What changed?', exact: true }).click();
  await expect(input).toHaveValue('What else?');
  await sendSide(pane);
  await expect(pane.getByText('Only in this side chat.')).toBeVisible();
  expect(key(3)).toBe(key(2));
  expect(key(2)).not.toBe(key(0));
});

test('a refused side follow-up returns to the open composer and can be sent once', async ({ page }) => {
  const calls = await prepare(page);
  await send(page, '/btw What changed?');
  const pane = page.locator('[data-side-chat]');
  const input = pane.getByRole('textbox');
  await expect(pane.getByText('Only in this side chat.')).toBeVisible();
  await page.route(`**/threads/${SIDE}/messages`, (route) =>
    route.fulfill({ status: 429, json: { detail: 'Rate limit exceeded. Please try again later.' } }), { times: 1 });
  await input.fill('Check the other quarter');
  await sendSide(pane);
  await expect(pane.getByText(/rate limit/i).first()).toBeVisible();
  await expect(input).toHaveValue('Check the other quarter');
  await sendSide(pane);
  await expect(pane.getByText('Only in this side chat.')).toHaveCount(2);
  await expect(pane.getByText('Check the other quarter', { exact: true })).toHaveCount(1);
  await expect(input).toHaveValue('');
  expect(JSON.parse(calls.sends[2][1]).request_key).toBe(JSON.parse(calls.sends[1][1]).request_key);
});

test('Retry reloads saved history in place and keeps the side draft', async ({ page }) => {
  const calls = await prepare(page);
  await send(page, '/btw What changed?');
  const pane = page.locator('[data-side-chat]');
  await expect(pane.getByText('Only in this side chat.')).toBeVisible();
  await page.getByRole('button', { name: 'Close What changed?' }).click();
  await expect(pane).toHaveCount(0);
  const path = `/api/v1/threads/${SIDE}/messages/replay`;
  await configureSSE({ method: 'GET', path, events: [
    { event: 'user_message', data: { thread_id: SIDE, turn_index: 0, content: 'Saved question', metadata: { msg_type: 'agent', workspace_id: WS } } },
    sseEvents.replayDone(),
  ] });
  await page.route(`**${path}*`, (route) => route.fulfill({ status: 503 }), { times: 1 });
  await page.getByRole('button', { name: 'Side chats', exact: true }).click();
  await page.getByRole('button', { name: 'What changed?', exact: true }).click();
  const retry = pane.getByRole('button', { name: 'Retry' });
  await expect(retry).toBeVisible();
  await pane.getByRole('textbox').fill('Keep this draft');
  await retry.click();
  await expect(pane.getByText('Saved question')).toBeVisible();
  await expect(retry).toHaveCount(0);
  await expect(pane.getByRole('textbox')).toHaveValue('Keep this draft');
  expect(calls.sends).toHaveLength(1);
});

test('IME confirmation keeps the draft until a separate hardware Enter', async ({ page }) => {
  const calls = await prepare(page);
  await send(page, '/btw What changed?');
  const pane = page.locator('[data-side-chat]');
  await expect(pane.getByText('Only in this side chat.')).toBeVisible();
  const input = pane.getByRole('textbox');
  for (const key of ['Control+Enter', 'Meta+Enter']) {
    await input.fill('a-b');
    await input.evaluate((el) => el.setSelectionRange(1, 2));
    await input.press(key);
    await expect(input).toHaveValue('a\nb');
  }
  await input.fill('报告');
  await expect(pane.getByRole('button', { name: 'Send message' })).toBeEnabled();
  await input.dispatchEvent('keydown', { key: 'Enter', keyCode: 229, isComposing: false });
  await expect(input).toHaveValue('报告');
  expect(calls.sends).toHaveLength(1);
  await sendSide(pane);
  await expect.poll(() => calls.sends.length).toBe(2);
  expect(calls.sends[1][1]).toContain('报告');
});

test('software Return adds a line and the side Send button submits both lines', async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  const calls = await prepare(page);
  await send(page, '/btw What changed?');
  const pane = page.locator('[data-side-chat]');
  await expect(pane.getByText('Only in this side chat.')).toBeVisible();
  const input = pane.getByRole('textbox');
  await input.fill('First line');
  await expect(pane.getByRole('button', { name: 'Send message' })).toBeEnabled();
  await page.evaluate(() => {
    Object.defineProperty(window.visualViewport, 'height', { value: document.documentElement.clientHeight - 300 });
    window.visualViewport.dispatchEvent(new Event('resize'));
  });
  await input.press('Enter');
  await expect(input).toHaveValue('First line\n');
  expect(calls.sends).toHaveLength(1);
  await input.pressSequentially('second line');
  await pane.getByRole('button', { name: 'Send message' }).click();
  await expect.poll(() => calls.sends.length).toBe(2);
  expect(calls.sends[1][1]).toContain('First line\\nsecond line');
});

test('a stalled Add to chat releases the button and allows another attempt', async ({ page }) => {
  await prepare(page);
  await send(page, '/btw What changed?');
  const pane = page.locator('[data-side-chat]');
  await expect(pane.getByText('Only in this side chat.')).toBeVisible();
  await page.clock.install();
  const url = `**/threads/${TH}/side-chats/${SIDE}/context*`;
  await page.route(url, (route) => route.fulfill({ json: {
    kind: 'reference', more: false, from_turn: 1, to_turn: 1, bookmark: 'first',
  } }));
  await page.route(url, () => {}, { times: 1 });
  const add = pane.getByRole('button', { name: 'Add to chat' });
  const pending = page.waitForRequest(url);
  await add.click();
  await pending;
  await page.clock.fastForward(31_000);
  await expect(pane.getByText(/Couldn’t attach/)).toBeVisible();
  await add.click();
  await expect(page.locator('.composer-quote-chip')).toHaveText(/What changed.*Turn 1/);
});
