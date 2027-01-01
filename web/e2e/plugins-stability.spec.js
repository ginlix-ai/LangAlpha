/**
 * DESIGN.md § Layout, measured on the Plugins page of someone in an
 * organization, where the narrowest column the app has meets its longest names.
 */
import { test, expect, mockAPI, resetMockServer } from './fixtures.js';
import { expectFits, expectStill } from './helpers/layout.js';
import { orgPlugins } from './helpers/orgPlugins.js';

const CONNECTORS = { url: '/plugins?tab=mcp', ready: (page) => page.locator('.surface-cell', { hasText: 'github' }) };
const CONNECTOR = { url: '/plugins?tab=mcp&detail=server:notion', ready: (page) => page.getByText('search_pages', { exact: true }) };
const SKILL = { url: '/plugins?tab=skills&detail=org:i-1', ready: (page) => page.getByTestId('org-version-4') };
const SECRETS = { url: '/plugins?tab=secrets', ready: (page) => page.locator('.vault-row').first() };
const ORDERS = { url: '/plugins?tab=brokerages&view=orders', ready: (page) => page.locator('.orders').getByText('NVDA').first() };

async function open(page, screen, { locale = 'en-US', ...overrides } = {}) {
  await page.context().addCookies([{ name: 'locale', value: locale, domain: '127.0.0.1', path: '/' }]);
  await mockAPI(page, { ...orgPlugins({ locale }), ...overrides });
  await page.goto(screen.url);
  await expect(screen.ready(page)).toBeVisible();
}

/** An answer held back until `answer()`. */
function hold(json) {
  let answer;
  const held = new Promise((resolve) => { answer = resolve; });
  return { answer: () => answer(), route: async (route) => { await held; await route.fulfill({ json }); } };
}

test.beforeEach(async ({ page }) => {
  await resetMockServer();
  await page.setViewportSize({ width: 1280, height: 900 });
});

test.describe('nothing leaves its box', () => {
  const SCREENS = { connectors: CONNECTORS, 'a connector': CONNECTOR, 'an organization skill': SKILL, secrets: SECRETS, orders: ORDERS };
  for (const [name, screen] of Object.entries(SCREENS)) {
    for (const locale of ['en-US', 'zh-CN']) {
      test(`${name}, ${locale}`, async ({ page }) => {
        await open(page, screen, { locale });
        for (const size of [{ width: 1680, height: 900 }, { width: 1280, height: 720 }, { width: 390, height: 844 }]) {
          await page.setViewportSize(size);
          await expect(screen.ready(page)).toBeVisible();
          await test.step(`${size.width} wide`, () => expect(() => expectFits(page.locator('.main'))).toPass({ timeout: 4000 }));
        }
      });
    }
  }
});

test('the delete question keeps the long name of what reads a key off its buttons', async ({ page }) => {
  await open(page, SECRETS);
  await page.locator('.vault-row').first().getByRole('button', { name: 'Delete' }).click();
  const strip = page.locator('.vault-confirm [role=group]');
  for (const width of [1280, 390]) {
    await page.setViewportSize({ width, height: 844 });
    const words = strip.locator('> span');
    // The text's own reach: its box stops at the buttons whether or not the words do.
    const past = () => words.evaluate((el) => {
      const text = document.createRange();
      text.selectNodeContents(el);
      return text.getBoundingClientRect().right - el.nextElementSibling.getBoundingClientRect().left;
    });
    expect(await past(), `${width} wide`).toBeLessThanOrEqual(0);
  }
});

test('the plans stand beside the orders where there is room, and over them in one line where there is not', async ({ page }) => {
  await open(page, ORDERS);
  const aside = page.getByTestId('plans-block');
  const line = page.getByTestId('trading-line');
  const list = page.locator('.orders');
  await page.setViewportSize({ width: 1680, height: 900 });
  await expect(aside).toBeVisible();
  await expect(line).toBeHidden();
  const [plans, orders] = [await aside.boundingBox(), await list.boundingBox()];
  expect(plans.x).toBeGreaterThan(orders.x + orders.width);
  expect(orders.width).toBeLessThanOrEqual(880);
  await page.setViewportSize({ width: 1100, height: 900 });
  await expect(aside).toBeHidden();
  await expect(line).toBeVisible();
});

test('a cell gives its line the room its menu only takes under the pointer', async ({ page }) => {
  await open(page, CONNECTORS);
  const cell = CONNECTORS.ready(page);
  const line = cell.locator('.surface-cell-l2');
  const state = cell.locator('.surface-state-off');
  const gap = async () => (await state.boundingBox()).x - (await line.evaluate((el) => el.getBoundingClientRect().right));
  const before = { gap: await gap(), line: await line.boundingBox() };
  // Nothing kept for the menu: the end is as wide as what it says, or its own
  // least, which a narrow font's "Off" does not fill.
  const spare = await cell.locator('.surface-cell-end').evaluate((end) => {
    const said = end.querySelector('.surface-state-off').getBoundingClientRect().width;
    return end.getBoundingClientRect().width - Math.max(said, parseFloat(getComputedStyle(end).minWidth));
  });
  expect(spare).toBeLessThanOrEqual(0.5);
  await expectStill(page, { cell }, () => cell.hover());
  await expect(cell.locator('.surface-cell-menu')).toHaveCSS('opacity', '1');
  expect({ gap: await gap(), line: await line.boundingBox() }).toEqual(before);
});

test('who a skill reaches comes before its history, and choosing moves nothing', async ({ page }) => {
  await open(page, SKILL);
  const main = page.locator('.main');
  const apply = main.getByRole('button', { name: 'Apply' });
  const team = main.getByText('Semis desk', { exact: true });
  const versions = main.getByRole('heading', { name: 'Versions' });
  expect((await team.boundingBox()).y).toBeLessThan((await versions.boundingBox()).y);

  const save = main.getByRole('button', { name: 'Save audience' });
  await expect(save).toBeDisabled();
  await expectStill(page, { apply, team, versions, save }, () => apply.click());
  await expect(save).toBeEnabled();
  await expectStill(page, { apply, team, versions, save }, () => main.getByRole('button', { name: 'Cancel' }).click());
});

test('what ships with the app waits for the rows above it', async ({ page }) => {
  const own = hold(orgPlugins()['GET /mcp/servers']);
  const org = hold(orgPlugins()['GET /mcp/org-connectors']);
  const builtIn = page.getByRole('heading', { name: 'Built in' });
  await open(page, { ...CONNECTORS, ready: () => page.locator('.animate-pulse').first() }, {
    'GET /mcp/servers': own.route, 'GET /mcp/org-connectors': org.route,
  });
  own.answer();
  await page.waitForTimeout(400);
  await expect(builtIn).toBeHidden();
  org.answer();
  await expect(builtIn).toBeVisible();
  await expect(page.getByText('snowflake')).toBeVisible();
});

test('learning which connectors read a key moves no key', async ({ page }) => {
  const servers = hold(orgPlugins()['GET /mcp/servers']);
  await open(page, SECRETS, { 'GET /mcp/servers': servers.route });
  await expectStill(page, { first: page.locator('.vault-row').first(), last: page.locator('.vault-row').last() }, async () => {
    servers.answer();
    await expect(page.getByText('Used by', { exact: false }).first()).toBeVisible();
  });
});
