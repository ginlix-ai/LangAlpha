/**
 * A share link pasted into the command palette opens inside the app's shell,
 * not on its public page: a file beside the files shared with the person in
 * their Drive, and what the Drive has no view of on a page of the shell.
 */
import { test, expect, mockAPI, configureSSE, getCapturedRequests, resetMockServer } from './fixtures.js';

const CODE = 'k7f2m9q1x4z8';

const visitorFile = {
  kind: 'file', access: 'public', audience: 'public', artifact_id: 'a1', name: 'report.html', path: 'results/report.html',
  title: 'Semis Q3 review', seq: 1, frame_base: '/api/v1/artifacts/g/x/', isolated: false, expires_in: 43200,
};

/** What the app is told of the link before it opens. */
const opens = (code, json, status = 200) =>
  configureSSE({ method: 'GET', path: `/api/v1/share-links/${code}/opens`, status, json });
const pageOnly = { kind: 'file', name: 'report.html', audience: 'public', audience_name: null, shared_by: null, place: null };

const DRIVE_ON = { 'GET /features': { features: [{ key: 'drive', enabled: true }] } };

/** A person with a Drive, and the list of files shared with them, which opening one adds to. */
async function mockDrive(page) {
  let files = [];
  await mockAPI(page, {
    ...DRIVE_ON,
    'GET /drive/spaces': {
      spaces: [{
        id: 'sp-personal', kind: 'personal', name: null, folder: 'personal', created_at: '2026-11-01T00:00:00Z', change_seq: 0, trash_days: 14,
        manager: true, purpose: 'files', can_publish: false, team_id: null,
        usage: { bytes: 0, entries: 0, max_bytes: 1e9, pool_bytes: null, max_entries: 1000, max_file_bytes: 1e8 },
      }],
    },
    'GET /drive/personal/entries': { entries: [] },
    'GET /shared-with-me': (route) => route.fulfill({ json: { files, truncated: false } }),
    'PUT /shared-with-me/*': (route) => {
      files = [{
        code: CODE, name: pageOnly.name, audience: 'public', audience_name: null, shared_by: null,
        updated_at: '2026-11-20T00:00:00Z', opened_at: '2026-11-21T00:00:00Z',
      }];
      return route.fulfill({ status: 204 });
    },
  });
}

async function openPalette(page, text) {
  await expect(page.locator('.app-sidebar, .sidebar').first()).toBeVisible();
  await page.keyboard.press('ControlOrMeta+k');
  const field = page.getByRole('combobox');
  await expect(field).toBeFocused();
  // One input event, as a paste sends it.
  await field.fill(text);
  return field;
}

test.beforeEach(async ({ page }) => {
  await resetMockServer();
  await mockAPI(page);
  await page.route('**/api/v1/artifacts/g/x/**', (route) =>
    route.fulfill({ contentType: 'text/html', body: '<body style="font:16px sans-serif;padding:32px"><h1>Semis Q3 review</h1><p>Published page.</p></body>' }));
});

test('a pasted file link opens in the Drive, joins the files shared with the person, and is saved as a copy', async ({ page, baseURL }) => {
  await mockDrive(page);
  await configureSSE({ method: 'GET', path: `/api/v1/public/shared/${CODE}`, json: visitorFile, status: 200 });
  await configureSSE({ method: 'POST', path: `/api/v1/share-links/${CODE}/copy`, status: 200, json: { kind: 'drive', space: 'personal', path: 'report (2).html', name: null } });
  await opens(CODE, pageOnly);
  await page.goto('/chat');
  await openPalette(page, `${baseURL}/a/${CODE}`);
  await expect(page.getByRole('option', { selected: true })).toContainText('View only · Anyone with the link');
  await page.keyboard.press('Enter');

  await expect(page).toHaveURL(new RegExp(`/drive\\?shared=1&link=${CODE}$`));
  const file = page.getByRole('region', { name: 'report.html' });
  await expect(file.getByText('Public link · View only')).toBeVisible();
  await expect(file.frameLocator('iframe').getByText('Published page.')).toBeVisible();
  await expect(page.getByTestId(`shared-row-${CODE}`)).toBeVisible();

  await file.getByRole('button', { name: 'Save a copy' }).click();
  await page.getByRole('dialog').getByRole('button', { name: 'Save a copy' }).click();
  await expect(page.getByText('Saved report (2).html to Drive').first()).toBeVisible();
  const copies = (await getCapturedRequests()).filter((r) => r.method === 'POST' && r.url.endsWith('/copy'));
  expect(copies.map((r) => r.body)).toEqual([{ to: { kind: 'drive', space: 'personal', folder: '' } }]);
  await page.getByRole('button', { name: 'Open', exact: true }).click();
  await expect(page).toHaveURL((url) => url.pathname === '/drive' && url.searchParams.get('file') === 'report (2).html');
});

test('with no Drive, a pasted file link opens in the shell, and a second one replaces it', async ({ page, baseURL }) => {
  await configureSSE({ method: 'GET', path: `/api/v1/public/shared/${CODE}`, json: visitorFile, status: 200 });
  await opens(CODE, pageOnly);
  await page.goto('/chat');
  await openPalette(page, `${baseURL}/a/${CODE}`);
  await expect(page.getByRole('option', { selected: true })).toContainText('View only · Anyone with the link');
  await page.keyboard.press('Enter');

  await expect(page).toHaveURL(new RegExp(`/shared/${CODE}$`));
  await expect(page.getByRole('heading', { name: 'Semis Q3 review' }).first()).toBeVisible();
  await expect(page.locator('.sidebar').first()).toBeVisible();
  // It fills the page column and nothing more.
  const [column, share] = await Promise.all([page.locator('.main').boundingBox(), page.locator('.share-page').boundingBox()]);
  expect(share).toEqual(column);

  await opens('gone00000000', { detail: 'Shared link not found' }, 404);
  await openPalette(page, `${baseURL}/a/gone00000000`);
  await expect(page.getByText("This link isn't available to you", { exact: false })).toBeVisible();
  await page.goto('/shared/gone00000000');
  await expect(page.getByText("You don't have access, or this link is unavailable")).toBeVisible();
  await expect(page.locator('.sidebar').first()).toBeVisible();
});

test('a pasted chat link opens in the shell', async ({ page, baseURL }) => {
  await configureSSE({
    method: 'GET', path: `/api/v1/public/shared/${CODE}`, status: 200,
    json: { kind: 'thread', thread_id: 't1', title: 'Shared Analysis', workspace_name: 'Research', permissions: { allow_files: false, allow_download: false } },
  });
  await configureSSE({
    method: 'GET', path: `/api/v1/public/shared/${CODE}/replay`,
    events: [
      { event: 'user_message', data: { thread_id: 't1', turn_index: 0, content: 'What is AAPL?', timestamp: '2025-01-01T00:00:00Z', metadata: { msg_type: 'agent', workspace_id: 'w' } } },
      { event: 'message_chunk', data: { thread_id: 't1', agent: 'model:test', id: 'r', role: 'assistant', content: 'Apple Inc is a technology company.', content_type: 'text', turn_index: 0 } },
      { event: 'replay_done', data: { thread_id: 't1' } },
    ],
  });
  await opens(CODE, { ...pageOnly, kind: 'thread', name: 'Shared Analysis' });
  await page.goto('/chat');
  await openPalette(page, `${baseURL}/s/${CODE}`);
  await page.keyboard.press('Enter');
  await expect(page).toHaveURL(new RegExp(`/shared/${CODE}$`));
  await expect(page.getByText('Apple Inc is a technology company.')).toBeVisible();
  await expect(page.locator('.sidebar').first()).toBeVisible();
  const [column, view] = await Promise.all([page.locator('.main').boundingBox(), page.locator('.pf-shell').last().boundingBox()]);
  expect(view).toEqual(column);
});

for (const [where, place, path, file] of [
  ['its Drive', { kind: 'drive', space: 'team-research', path: 'Coverage/coverage.md', name: 'Research' }, '/drive', 'Open in Drive'],
  ['its shared workspace', { kind: 'workspace', workspace_id: 'ws-shared-1', path: 'results/q3.md', name: 'Earnings' }, '/chat/ws-shared-1', 'Open in workspace'],
]) {
  test(`a pasted link to a file the reader has in ${where} opens it there`, async ({ page, baseURL }) => {
    await mockAPI(page, DRIVE_ON);
    await opens(CODE, { ...pageOnly, audience: 'team', place });
    await page.goto('/chat');
    await openPalette(page, `${baseURL}/a/${CODE}`);
    await expect(page.getByRole('option', { selected: true })).toContainText('Can edit');
    await expect(page.getByText(file).first()).toBeVisible();
    const there = page.waitForURL((url) => url.pathname === path);
    await page.keyboard.press('Enter');
    await there;
  });
}

test('in a browser, the published page has a way to the live file for someone in its workspace', async ({ page }) => {
  await configureSSE({
    method: 'GET', path: `/api/v1/public/shared/${CODE}`, status: 200,
    json: { ...visitorFile, audience: 'organization', workspace: { id: 'ws-shared-1', path: 'results/report.html' } },
  });
  await page.goto(`/a/${CODE}`);
  const there = page.waitForURL((url) => url.pathname === '/chat/ws-shared-1');
  await page.getByRole('button', { name: 'Open in workspace' }).click();
  await there;
});
