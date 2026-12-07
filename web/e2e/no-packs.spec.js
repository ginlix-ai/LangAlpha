/**
 * The app built with no pack (`VITE_PACKS=`), as a product of its own: it opens
 * on the chat, offers no page, section or search a pack brings, and asks the
 * server for nothing only a pack serves. Runs only with E2E_PACKS=none, which
 * serves that build (playwright.config.js); every other spec is written against
 * the default build.
 */
import { test, expect, mockAPI } from './fixtures.js';
import { defaultResponses } from './helpers/mockResponses.js';
import { TH, chatViewOverrides, replayNothing } from './helpers/chatScenario.js';

/** What a pack would ask the server for. A build with no pack asks none of it. */
const PACK_ENDPOINTS = /\/api\/v1\/(market-data|users\/me\/(watchlists|portfolio)|calendar|insights|orders|brokerages)\b/;

const prefs = defaultResponses['GET /users/me/preferences'];
const onboarding = prefs.other_preference.onboarding;

/** Every page intro already seen, so none opens over the page under test. */
const PREFERENCES = {
  ...prefs,
  other_preference: {
    ...prefs.other_preference,
    onboarding: {
      ...onboarding,
      pageIntrosSeen: { ...onboarding.pageIntrosSeen, automations: 1, plugins: 1, settings: 1, drive: 1, library: 1 },
    },
  },
};

/** The base calls the pages below make that the shared defaults leave out. */
const BASE_CALLS = {
  'GET /users/me/preferences': PREFERENCES,
  'GET /automations': { automations: [], total: 0 },
};

/** How long the page must go without starting or ending a request to count as settled. */
const SETTLE_MS = 1000;
const SETTLE_LIMIT_MS = 15_000;

/**
 * Mocks the app's API and records what the page asks for that the build should
 * not: anything of a pack's, and any of its own files that is missing (a chunk
 * or a catalog the build left out but still loads). An API call the mocks do
 * not answer comes back 404 from the mock server whatever the build, so that
 * says nothing about the build and is not counted.
 */
async function watchAPI(page, overrides = {}) {
  await mockAPI(page, { ...BASE_CALLS, ...overrides });
  const missing = [];
  const packCalls = [];
  const traffic = { last: Date.now(), featuresRead: false };
  const stir = () => {
    traffic.last = Date.now();
  };
  page.on('request', stir);
  page.on('requestfinished', stir);
  page.on('requestfailed', stir);
  page.on('response', (response) => {
    const url = new URL(response.url());
    if (url.pathname === '/api/v1/features') traffic.featuresRead = true;
    const ownFile = url.origin === new URL(page.url() || response.url()).origin && !url.pathname.startsWith('/api/');
    if (response.status() === 404 && ownFile) missing.push(`${response.request().method()} ${response.url()}`);
  });
  page.on('request', (request) => {
    if (PACK_ENDPOINTS.test(new URL(request.url()).pathname)) packCalls.push(`${request.method()} ${request.url()}`);
  });
  return { traffic, missing, packCalls };
}

/**
 * What a pack asks for once the features read answers (a gate's query, a
 * provider's first poll) starts after the page looks ready, so the checks wait
 * for that answer and then for the requests it set off to end. A request that
 * stays open, such as a stream, does not hold the wait: only one starting or
 * ending does.
 */
async function expectQuiet({ traffic, missing, packCalls }) {
  await expect
    .poll(() => traffic.featuresRead && Date.now() - traffic.last >= SETTLE_MS, {
      message: 'the page settles after the features read answers',
      timeout: SETTLE_LIMIT_MS,
      intervals: [250],
    })
    .toBe(true);
  expect(missing, 'files of the app answered 404').toEqual([]);
  expect(packCalls, 'requests for a pack’s data').toEqual([]);
}

/** The sidebar's nav, where every page the app offers has its entry. */
const navOf = (page) => page.getByRole('navigation').first();

test.describe('a build with no pack', () => {
  for (const at of ['/', '/dashboard', '/market', '/orders', '/nowhere']) {
    test(`${at} lands on the chat`, async ({ page }) => {
      const api = await watchAPI(page);
      await page.goto(at);
      await expect(page).toHaveURL(/\/chat$/);
      await expect(navOf(page).getByRole('button', { name: 'Automations' })).toBeVisible();
      await expectQuiet(api);
    });
  }

  test('the nav offers no page of a pack', async ({ page }) => {
    const api = await watchAPI(page);
    await page.goto('/chat');
    const nav = navOf(page);
    await expect(nav.getByRole('button', { name: 'Automations' })).toBeVisible();
    for (const name of ['Dashboard', 'Market View', 'Orders']) {
      await expect(nav.getByRole('button', { name, exact: true })).toHaveCount(0);
      await expect(nav.getByRole('link', { name, exact: true })).toHaveCount(0);
    }
    await expectQuiet(api);
  });

  test('Settings has no Investing or Trading section', async ({ page }) => {
    const api = await watchAPI(page);
    await page.goto('/settings');
    await expect(page.getByRole('link', { name: 'General' }).or(page.getByRole('tab', { name: 'General' })).first()).toBeVisible();
    for (const name of [/Investing/, /^Trading$/]) {
      await expect(page.getByRole('link', { name })).toHaveCount(0);
      await expect(page.getByRole('tab', { name })).toHaveCount(0);
    }
    await expectQuiet(api);
  });

  test('the command palette searches no tickers', async ({ page }) => {
    const api = await watchAPI(page);
    await page.goto('/chat');
    await navOf(page).getByRole('button', { name: 'Search' }).click();
    const field = page.getByRole('combobox').or(page.getByRole('textbox')).filter({ visible: true }).last();
    await expect(field).toHaveAttribute('placeholder', 'Search threads, files, settings, or ask anything');
    await field.fill('$AAPL');
    await expect(page.getByText('Tickers', { exact: true })).toHaveCount(0);
    await expectQuiet(api);
  });

  test('Automations offers no price trigger and says nothing of prices', async ({ page }) => {
    const api = await watchAPI(page);
    await page.goto('/automations');
    await expect(page.getByText('Run the agent on a schedule.', { exact: true })).toBeVisible();
    await expect(page.getByText(/price/i)).toHaveCount(0);
    // With no automation yet, the page lists where to start instead of a menu.
    await page.getByRole('button', { name: /Blank automation/ }).click();
    await expect(page.getByText('On a schedule').first()).toBeVisible();
    await expect(page.getByText('On a price move')).toHaveCount(0);
    await expectQuiet(api);
  });

  test('a thread opens and takes a message', async ({ page }) => {
    const api = await watchAPI(page, chatViewOverrides());
    await replayNothing();
    await page.goto(`/chat/t/${TH}`);
    const composer = page.getByRole('textbox', { name: 'Message to the agent' });
    await expect(composer).toBeVisible();
    await composer.fill('Summarize the files in this workspace');
    await expect(composer).toHaveValue('Summarize the files in this workspace');
    await expectQuiet(api);
  });
});
