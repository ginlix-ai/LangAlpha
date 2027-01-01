/**
 * Another account signs in from a second tab, with no sign-out between: the
 * first tab lets go of everything the last account had open, and nothing it
 * was still about to save reaches the next one.
 */
import { Buffer } from 'node:buffer';
import { test, expect, mockAPI, configureSSE, resetMockServer } from './fixtures.js';
import { chatViewOverrides, TH, WS } from './helpers/chatScenario.js';
import { serveMonacoLocally } from './helpers/serveMonaco.js';
import { sampleThread, sseEvents } from './helpers/mockResponses.js';

const sessionOf = (id) => ({
  access_token: `token-${id}`,
  refresh_token: `refresh-${id}`,
  token_type: 'bearer',
  expires_in: 3600,
  expires_at: Math.floor(Date.now() / 1000) + 3600,
  user: { id, email: `${id}@example.com`, aud: 'authenticated', app_metadata: {}, user_metadata: {} },
});

/** Who a request goes out as. */
const sentAs = (request) => request.headers().authorization?.replace('Bearer token-', '') ?? 'nobody';

/** Signs `ana` in to the browser, and records every write either account's tabs send. */
async function signedIn(context, baseURL) {
  await context.addCookies([{
    name: 'langalpha-auth',
    value: `base64-${Buffer.from(JSON.stringify(sessionOf('ana'))).toString('base64url')}`,
    url: baseURL,
  }]);
  const writes = [];
  context.on('request', (request) => {
    if (request.method() === 'GET' || !request.url().includes('/api/v1/')) return;
    writes.push({ as: sentAs(request), body: request.postData() ?? '' });
  });
  return writes;
}

/** `ben` follows an emailed sign-in link in a tab of his own. */
async function signInElsewhere(context) {
  const tab = await context.newPage();
  await mockAPI(tab);
  await tab.route('https://example.supabase.co/auth/v1/verify*', (route) =>
    route.fulfill({ json: sessionOf('ben'), headers: { 'access-control-allow-origin': '*' } }));
  await tab.goto('/auth/confirm?token_hash=abc&type=magiclink');
  await expect(tab).toHaveURL(/\/dashboard$/);
}

test.beforeEach(resetMockServer);

test('an open chat goes at once, and its address with it', async ({ page, context, baseURL }) => {
  await signedIn(context, baseURL);
  await mockAPI(page, {
    ...chatViewOverrides(),
    // His read of her thread is still out, so no refusal closes the chat for him.
    [`GET /threads/${TH}`]: (route) => (sentAs(route.request()) === 'ana' ? route.fulfill({ json: sampleThread() }) : undefined),
  });
  await page.route('**/messages/replay*', (route) => (sentAs(route.request()) === 'ana' ? route.fallback() : undefined));
  await configureSSE({
    method: 'GET',
    path: `/api/v1/threads/${TH}/messages/replay`,
    events: [sseEvents.userMessage('What did my order fill at?'), sseEvents.replayDone()],
  });
  await page.goto(`/chat/t/${TH}`);
  const message = page.getByText('What did my order fill at?');
  await expect(message).toBeVisible();
  // The next page arrives only once this one is empty. The page says so itself:
  // Playwright's reads wait for a navigation already under way.
  const empty = page.waitForEvent('console', (said) => said.text() === 'nothing left on the page');
  await page.evaluate(() => {
    const root = document.getElementById('root');
    new MutationObserver(() => { if (!root.textContent) console.log('nothing left on the page'); })
      .observe(root, { childList: true, subtree: true });
  });
  await page.route(/\/app$/, async (route) => { await empty; await route.continue(); });

  await signInElsewhere(context);

  await empty;
  await expect(page).toHaveURL(/\/dashboard$/);
  // What the chat files as it closes, to be reopened, would be his to reopen.
  expect(await page.evaluate(() => sessionStorage.getItem('user:ben:chat_session_restore'))).toBeNull();
});

test('an edit still waiting to save never reaches the next account', async ({ page, context, baseURL }) => {
  const writes = await signedIn(context, baseURL);
  await mockAPI(page);
  await page.goto('/settings?section=account');
  const name = page.getByRole('textbox', { name: 'Name' });
  await expect(name).toHaveValue('Test User');
  // Each letter puts the save off again, so one is always waiting as he signs in.
  await name.evaluate((field) => {
    const { set } = Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, 'value');
    setInterval(() => {
      set.call(field, `${field.value}~`);
      field.dispatchEvent(new Event('input', { bubbles: true }));
    }, 100);
  });
  await expect(name).toHaveValue(/~/);

  // The next page is slow enough for a save made as this one closes to go out.
  await page.route(/\/app$/, async (route) => { await new Promise((resolve) => setTimeout(resolve, 1_500)); await route.continue(); });

  await signInElsewhere(context);

  await expect(page).toHaveURL(/\/dashboard$/);
  expect(writes.filter(({ as, body }) => as !== 'ana' && body.includes('~'))).toEqual([]);
});

test('a new password typed for one account is not left for the next', async ({ page, context, baseURL }) => {
  await signedIn(context, baseURL);
  await mockAPI(page);
  await page.goto('/reset-password');
  const password = page.locator('input[autocomplete="new-password"]').first();
  await password.fill('ana-new-password-1');

  await signInElsewhere(context);

  await expect(page).toHaveURL(/\/dashboard$/);
});

test('a file with unsaved changes does not ask the next account about them', async ({ page, context, baseURL }) => {
  await signedIn(context, baseURL);
  await serveMonacoLocally(page);
  await mockAPI(page, {
    ...chatViewOverrides(),
    [`GET /workspaces/${WS}/files`]: { files: ['notes.md'] },
    [`GET /workspaces/${WS}/files/read`]: { workspace_id: WS, path: 'notes.md', content: 'line one', mime: 'text/markdown', truncated: false },
  });
  await configureSSE({ method: 'GET', path: `/api/v1/threads/${TH}/messages/replay`, events: [sseEvents.replayDone()] });
  await page.goto(`/chat/t/${TH}`);
  await page.locator('button[title="Workspace Files"]').click();
  await page.getByRole('treeitem', { name: 'notes.md' }).dispatchEvent('click');
  await page.locator('button[title="Edit file"]').click();
  const lines = page.locator('.monaco-editor .view-lines');
  await lines.click();
  await page.keyboard.type('hers ');
  await expect(page.locator('button[title="Save (Cmd+S)"]')).toBeEnabled();
  let asked = 0;
  page.on('dialog', (dialog) => {
    asked += 1;
    void dialog.dismiss();
  });

  await signInElsewhere(context);

  await expect(page).toHaveURL(/\/dashboard$/);
  expect(asked).toBe(0);
});

test('a reset link opened over another account keeps its new-password form', async ({ page, context, baseURL }) => {
  await signedIn(context, baseURL);
  await mockAPI(page);
  await page.route('https://example.supabase.co/auth/v1/verify*', (route) =>
    route.fulfill({ json: sessionOf('ben'), headers: { 'access-control-allow-origin': '*' } }));
  const verified = page.waitForResponse(/\/auth\/v1\/verify/);

  await page.goto('/reset-password?token_hash=abc&type=recovery');

  await verified;
  await page.locator('input[autocomplete="new-password"]').first().fill('ben-new-password-1');
  await expect(page).toHaveURL(/\/reset-password/);
});
