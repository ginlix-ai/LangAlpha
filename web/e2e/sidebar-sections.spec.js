/**
 * The sidebar's sections (Bots, Workspaces, Shared) in their one list: each
 * folds on its own, and its header stays on the list's edge while its rows
 * scroll. Sticky boxes and scroll offsets need a real layout.
 */
import { configureSSE, mockAPI, releaseSSE, resetMockServer, test, expect } from './fixtures.js';
import { chatViewOverrides, replayNothing, TH } from './helpers/chatScenario.js';
import { defaultResponses, sampleThread, sampleWorkspace } from './helpers/mockResponses.js';

const wsId = (n) => `a0000005-0000-4000-8000-0000000000${String(n).padStart(2, '0')}`;
const WORKSPACES = Array.from({ length: 14 }, (_, i) => sampleWorkspace({ workspace_id: wsId(i), name: `Desk ${i}`, sort_order: i }));
const SHARED = Array.from({ length: 24 }, (_, i) => ({
  workspace: sampleWorkspace({ workspace_id: wsId(50 + i), name: `Team ${i}` }),
  shared: { role: 'member', can_manage: false, everyone: true, created_by: null, sharing: 'members', can_share_out: true, can_change_links: true, member_bots: true },
}));
const LAST = WORKSPACES.at(-1);
const WORK = sampleThread({
  thread_id: 'b0000005-0000-4000-8000-000000000001', workspace_id: LAST.workspace_id,
  title: 'Momentum review', bot_id: 'b0', bot_role: 'work',
});
const BOTS = ['Max', 'Rio', 'Otto', 'Ada', 'Kit'].map((name, i) => ({
  bot_id: `b${i}`, thread_id: null, thread_workspace_id: null, name, handle: name.toLowerCase(),
  description: 'Research briefs', reach: 'all', workspace_id: null, conversation: null, settings: {},
}));

const list = (page) => page.locator('.nav-panel-scroll');
const head = (page, name) => list(page).locator('.sidebar-section-header').filter({ hasText: name });
const title = (page, name) => head(page, name).getByRole('button', { name, exact: typeof name === 'string' });
const row = (page, name) => list(page).locator('.nav-panel-row').filter({ hasText: name }).first();
const scrollTo = (page, top) => list(page).evaluate((el, y) => { el.scrollTop = y; }, top);
const scrolled = (page) => list(page).evaluate((el) => el.scrollTop);
/** How far a header sits from the list's top edge, and from its bottom one. */
const edges = async (page, name) => {
  const [box, view] = [await head(page, name).boundingBox(), await list(page).boundingBox()];
  return { top: Math.round(box.y - view.y), foot: Math.round(view.y + view.height - box.y - box.height) };
};
const top = async (page, name) => (await edges(page, name)).top;

/** The app with every section in it. `work` is what Max handed off. */
const responses = (work = WORK) => ({
  'GET /users/me': { ...defaultResponses['GET /users/me'], organization: { id: 'org', name: 'TQX' } },
  'GET /features': { features: [{ key: 'bots', enabled: true }, { key: 'shared_workspaces', enabled: true }] },
  'GET /bots': { bots: BOTS },
  'GET /bots/b0/threads': { threads: [work], total: 1 },
  'GET /workspaces': { workspaces: WORKSPACES, total: WORKSPACES.length, limit: 20, offset: 0 },
  'GET /shared-workspaces': { workspaces: SHARED, can_create: true },
  'GET /threads': { threads: [work], total: 1 },
});

async function sectionsDrawn(page, work = WORK) {
  await expect(row(page, work.title)).toBeVisible({ timeout: 15_000 });
  await expect(row(page, 'Desk 0')).toBeAttached();
  await expect(head(page, 'Shared')).toBeAttached();
}

/** Opens the app with the sidebar's list drawn. */
async function open(page, work = WORK, more = {}) {
  await mockAPI(page, { ...responses(work), ...more });
  await page.goto('/chat');
  await sectionsDrawn(page, work);
  // The tree paints static and swaps in its drag layer at idle, replacing the
  // rows, and a row measured across that swap has no box. The drag layer's rows
  // carry aria-describedby, the static ones and a phone's do not.
  await expect(row(page, 'Desk 0')).toHaveAttribute('aria-describedby', /.+/);
}

/**
 * Puts WORK past the first page of its workspace's threads, and holds the read
 * that reaches it (paging grows the limit) until `answer`.
 */
async function holdNextPage(page) {
  const others = Array.from({ length: 10 }, (_, i) => sampleThread({ thread_id: `c0000005-0000-4000-8000-0000000000${10 + i}`, workspace_id: LAST.workspace_id, title: `Other ${i}` }));
  const page2 = { asked: false, answer: () => {} };
  const held = new Promise((r) => { page2.answer = r; });
  await page.route((url) => url.pathname.endsWith('/threads') && url.searchParams.get('workspace_id') === LAST.workspace_id, async (route) => {
    const later = Number(new URL(route.request().url()).searchParams.get('limit')) > 10;
    if (later) {
      page2.asked = true;
      await held;
    }
    await route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify({ threads: later ? [...others, WORK] : others, total: 11 }) });
  });
  return page2;
}

test.beforeEach(async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 760 });
  await resetMockServer();
});

test('each section folds on its own, and stays folded across a reload', async ({ page }) => {
  await open(page);
  await title(page, 'Bots').click();
  await expect(title(page, 'Bots')).toHaveAttribute('aria-expanded', 'false');
  await expect(row(page, 'Max')).toBeHidden();
  await expect(row(page, 'Desk 0')).toBeVisible();

  await title(page, 'Workspaces').click();
  await expect(row(page, 'Desk 0')).toBeHidden();
  await expect(row(page, 'Team 0')).toBeVisible();

  await title(page, /^Shared/).click();
  await expect(row(page, 'Team 0')).toBeHidden();

  await title(page, 'Bots').click();
  await expect(row(page, 'Max')).toBeVisible();

  await page.reload();
  await expect(row(page, 'Max')).toBeVisible({ timeout: 15_000 });
  await expect(title(page, 'Workspaces')).toHaveAttribute('aria-expanded', 'false');
  await expect(title(page, /^Shared/)).toHaveAttribute('aria-expanded', 'false');
  await expect(row(page, 'Desk 0')).toBeHidden();
});

test('a header holds the top while its rows scroll, then gives it to the next', async ({ page }) => {
  await open(page);
  await scrollTo(page, 100);
  expect(await top(page, 'Bots')).toBe(0);

  await list(page).evaluate((el) => el.querySelector('[data-ws-id$="05"] .nav-panel-row').scrollIntoView({ block: 'start' }));
  expect(await top(page, 'Workspaces')).toBe(0);
  expect(await top(page, 'Bots')).toBeLessThan(0);
  // A row scrolled to by the browser stops clear of the header.
  const [first, header] = [await row(page, 'Desk 5').boundingBox(), await head(page, 'Workspaces').boundingBox()];
  expect(first.y).toBeGreaterThanOrEqual(header.y + header.height - 1);

  await scrollTo(page, 10_000);
  expect(await top(page, 'Shared')).toBe(0);
  expect(await top(page, 'Workspaces')).toBeLessThan(0);
});

test('folding a section scrolled under its header leaves the header in view', async ({ page }) => {
  await open(page);
  await list(page).evaluate((el) => el.querySelector('[data-ws-id$="08"] .nav-panel-row').scrollIntoView({ block: 'start' }));
  expect(await top(page, 'Workspaces')).toBe(0);
  await title(page, 'Workspaces').click();
  await expect(row(page, 'Desk 8')).toBeHidden();
  await expect(title(page, 'Workspaces')).toBeInViewport();
  expect(await top(page, 'Workspaces')).toBeGreaterThanOrEqual(0);
});

test('Workspaces waits on the bottom edge while below the fold, and a click brings its rows up', async ({ page }) => {
  await open(page);
  await page.setViewportSize({ width: 1280, height: 560 });
  await expect.poll(async () => (await edges(page, 'Workspaces')).foot).toBe(0);
  await title(page, 'Workspaces').click();
  await expect(title(page, 'Workspaces')).toHaveAttribute('aria-expanded', 'true');
  await expect.poll(() => top(page, 'Workspaces')).toBe(0);
  await expect(row(page, 'Desk 0')).toBeInViewport();

  // Folded, the same click unfolds it and follows its rows.
  await title(page, 'Workspaces').click();
  await expect(row(page, 'Desk 0')).toBeHidden();
  await scrollTo(page, 0);
  await expect.poll(async () => (await edges(page, 'Workspaces')).foot).toBe(0);
  await title(page, 'Workspaces').click();
  await expect.poll(() => top(page, 'Workspaces')).toBe(0);
  await expect(row(page, 'Desk 0')).toBeInViewport();
});

test('a thread reached by Tab stops clear of the header held on the bottom edge', async ({ page }) => {
  await open(page);
  const thread = row(page, 'Momentum review').getByRole('button', { name: 'Momentum review' });
  // A window short enough to end the list right above Max's thread.
  const [box, view] = [await thread.boundingBox(), await list(page).boundingBox()];
  await page.setViewportSize({ width: 1280, height: Math.round(760 - (view.y + view.height - box.y)) });
  await expect.poll(async () => (await edges(page, 'Workspaces')).foot).toBe(0);
  await row(page, 'Max').getByRole('button').last().focus();
  await scrollTo(page, 0);
  await page.keyboard.press('Tab');
  await expect(thread).toBeFocused();
  const [reached, header] = [await thread.boundingBox(), await head(page, 'Workspaces').boundingBox()];
  expect(reached.y + reached.height).toBeLessThanOrEqual(header.y);
});

test.describe('a folded Bots section', () => {
  const waiting = (page) => head(page, 'Bots').getByRole('img', { name: 'Waiting for your input' });
  const interrupted = { run_status: 'interrupted', latest_run_id: 'run-1', latest_run_seq: 4, last_seen_run_seq: 0 };
  const chat = sampleThread({ thread_id: 'b0000005-0000-4000-8000-000000000009', workspace_id: LAST.workspace_id, title: 'Rio', bot_id: 'b1', bot_role: 'conversation' });
  /** Opens the app with Rio's own chat and Max's handed-off thread as given. */
  const openWith = async (page, { rio = {}, work = {} }) => {
    const bots = BOTS.map((bot) => (bot.bot_id === 'b1'
      ? { ...bot, thread_id: chat.thread_id, thread_workspace_id: chat.workspace_id, conversation: { ...chat, ...rio } } : bot));
    await open(page, { ...WORK, ...work }, { 'GET /bots': { bots } });
  };

  for (const [who, state] of [
    ['a bot', { rio: interrupted }],
    ['a thread a bot handed work to', { work: interrupted }],
  ]) {
    test(`says that ${who} waits on the person, and only while folded`, async ({ page }) => {
      await openWith(page, state);
      await expect(list(page).getByRole('img', { name: 'Waiting for your input' })).toHaveCount(1);
      await expect(waiting(page)).toBeHidden();
      await title(page, 'Bots').click();
      await expect(waiting(page)).toBeVisible();
      await title(page, /^Bots/).click();
      await expect(waiting(page)).toBeHidden();
    });
  }

  test('says so when the wait begins while it is folded, and stops when it ends', async ({ page }) => {
    const run = { thread_id: chat.thread_id, workspace_id: chat.workspace_id, run_id: 'run-5' };
    await configureSSE({
      method: 'GET',
      path: '/api/v1/users/me/thread-events',
      delay: 10,
      events: [
        { event: 'thread_lifecycle', data: { ...run, type: 'run_settled', run_seq: 5, status: 'interrupted' }, holdUntil: 'waits' },
        { event: 'thread_lifecycle', data: { ...run, type: 'run_started', run_id: 'run-6', run_seq: 6, status: 'running' }, holdUntil: 'answered' },
      ],
    });
    await openWith(page, {});
    await title(page, 'Bots').click();
    await expect(row(page, 'Rio')).toBeHidden();
    await expect(waiting(page)).toBeHidden();
    await expect(head(page, 'Bots').getByRole('button').first()).toHaveAccessibleName('Bots');
    await releaseSSE('waits');
    await expect(waiting(page)).toBeVisible();
    await expect(head(page, 'Bots').getByRole('button').first()).toHaveAccessibleName('Bots Waiting for your input');
    await releaseSSE('answered');
    await expect(waiting(page)).toBeHidden();
  });

  test('says nothing of a bot with something new to read', async ({ page }) => {
    await openWith(page, { rio: { ...interrupted, run_status: 'completed' } });
    await expect(row(page, 'Rio').getByRole('img', { name: 'Finished, not yet viewed' })).toBeVisible();
    await title(page, 'Bots').click();
    await expect(row(page, 'Rio')).toBeHidden();
    await expect(waiting(page)).toBeHidden();
  });
});

test.describe('Show in workspace', () => {
  // A bot's thread listed in its workspace too, so its own row is the target.
  test.beforeEach(async ({ page }) => {
    await page.addInitScript(() => localStorage.setItem('nav.display', JSON.stringify({ botThreadsIn: 'both', foldedSections: ['workspaces', 'shared'] })));
  });

  for (const [where, workspace, section] of [
    ['the last of the person\'s own', LAST, 'Workspaces'],
    ['the last shared', SHARED.at(-1).workspace, /^Shared/],
  ]) {
    test(`unfolds the section and brings the row clear of its edges: ${where}`, async ({ page }) => {
      await open(page, { ...WORK, workspace_id: workspace.workspace_id });
      await row(page, 'Momentum review').click({ button: 'right' });
      await page.getByRole('menuitem', { name: 'Show in workspace' }).click();
      await expect(title(page, section)).toHaveAttribute('aria-expanded', 'true');
      const target = list(page).locator(`[data-ws-id="${workspace.workspace_id}"] .nav-panel-row`).filter({ hasText: 'Momentum review' });
      await expect(target).toHaveClass(/nav-panel-row-flash/);
      await expect.poll(async () => {
        const [box, view] = [await target.boundingBox(), await list(page).boundingBox()];
        return box.y >= view.y + 36 && box.y + box.height <= view.y + view.height;
      }).toBe(true);
    });
  }

  test('leaves the list alone once the section is folded again while its threads load', async ({ page }) => {
    await open(page);
    const next = await holdNextPage(page);
    await row(page, 'Momentum review').click({ button: 'right' });
    await page.getByRole('menuitem', { name: 'Show in workspace' }).click();
    await expect.poll(() => next.asked).toBe(true);
    await expect(title(page, 'Workspaces')).toHaveAttribute('aria-expanded', 'true');
    await title(page, 'Workspaces').click();
    await expect(row(page, 'Desk 0')).toBeHidden();
    // With Shared open there is a list to be scrolled down.
    await title(page, /^Shared/).click();
    await expect(row(page, 'Team 23')).toBeVisible();
    await expect.poll(async () => { await scrollTo(page, 300); return scrolled(page); }).toBe(300);
    next.answer();
    await expect(list(page).locator(`[data-ws-id="${LAST.workspace_id}"]`).getByText('Momentum review')).toBeAttached();
    await page.waitForTimeout(1000);
    await expect(title(page, 'Workspaces')).toHaveAttribute('aria-expanded', 'false');
    expect(await scrolled(page)).toBe(300);
  });
});

test.describe('under a finger', () => {
  test.use({ hasTouch: true, isMobile: true });
  test('a header keeps its touch to itself and shows its buttons', async ({ page }) => {
    await open(page);
    await scrollTo(page, 200);
    await expect(head(page, 'Bots').getByRole('button', { name: 'New bot' }).locator('..')).toHaveCSS('opacity', '1');
    const [header, first] = [await head(page, 'Workspaces').boundingBox(), await row(page, 'Desk 0').boundingBox()];
    expect(header.height).toBeGreaterThanOrEqual(44);
    await page.touchscreen.tap(first.x + 60, first.y + 2);
    await expect(title(page, 'Workspaces')).toHaveAttribute('aria-expanded', 'true');
    await page.touchscreen.tap(header.x + 60, header.y + header.height - 2);
    await expect(title(page, 'Workspaces')).toHaveAttribute('aria-expanded', 'false');
  });
});

test.describe("the phone's drawer", () => {
  test.use({ hasTouch: true, isMobile: true });
  const menu = (page) => page.getByRole('button', { name: 'Menu', exact: true });

  test.beforeEach(async ({ page }) => {
    await page.setViewportSize({ width: 390, height: 760 });
    await page.addInitScript(() => localStorage.setItem('nav.display', JSON.stringify({ botThreadsIn: 'both' })));
    await mockAPI(page, { ...chatViewOverrides(), ...responses() });
    await replayNothing();
    await page.goto(`/chat/t/${TH}`);
    await menu(page).tap();
    await sectionsDrawn(page);
  });

  test('folds a section, and holds its header over its rows', async ({ page }) => {
    await scrollTo(page, 500);
    expect(await top(page, 'Workspaces')).toBe(0);
    await title(page, 'Workspaces').tap();
    await expect(row(page, 'Desk 0')).toBeHidden();
    await expect(head(page, 'Workspaces')).toBeInViewport();
  });

  test('keeps a section folded over a reveal still loading, closed and opened again', async ({ page }) => {
    const next = await holdNextPage(page);
    await row(page, 'Momentum review').click({ button: 'right' });
    await page.getByRole('menuitem', { name: 'Show in workspace' }).click();
    await expect.poll(() => next.asked).toBe(true);
    await title(page, 'Workspaces').tap();
    await expect(title(page, 'Workspaces')).toHaveAttribute('aria-expanded', 'false');
    await page.getByRole('button', { name: 'Minimize' }).tap();
    await expect(list(page)).toHaveCount(0);
    await menu(page).tap();
    await expect(title(page, 'Workspaces')).toHaveAttribute('aria-expanded', 'false');
    next.answer();
    await expect(list(page).locator(`[data-ws-id="${LAST.workspace_id}"]`).getByText('Momentum review')).toBeAttached();
    await expect(title(page, 'Workspaces')).toHaveAttribute('aria-expanded', 'false');
  });
});
