/**
 * What DESIGN.md § Layout asks of a screen, measured: what the reader pressed or
 * pointed at does not move, a page arrives in its final shape, pages of one kind
 * share a frame, and nothing leaves its box at any width in either language.
 * The dialogs themselves are in e2e/dialog-gallery.spec.js.
 */
import { test, expect, mockAPI, resetMockServer } from './fixtures.js';
import { expectFits, expectStill } from './helpers/layout.js';
import { WS_ID, sharedSpaces } from './helpers/sharedSpaces.js';

const GROUPS = { url: `/chat/${WS_ID}`, ready: (page) => page.getByTestId('group-chat-row').first() };
const DRIVE = { url: '/drive?space=org', ready: (page) => page.locator('.drive-row').first() };
const KNOWLEDGE = { url: '/drive?space=kb', ready: (page) => page.locator('.kb-row, .drive-title').first() };

async function open(page, screen, options = {}, overrides = {}) {
  await page.context().addCookies([{ name: 'locale', value: options.locale ?? 'en-US', domain: '127.0.0.1', path: '/' }]);
  await mockAPI(page, { ...sharedSpaces(options), ...overrides });
  await page.goto(screen.url);
  await expect(screen.ready(page)).toBeVisible();
}

test.beforeEach(async () => { await resetMockServer(); });

test.describe('nothing leaves its box', () => {
  const SCREENS = { 'group chats': [GROUPS], drive: [DRIVE], 'a knowledge base': [KNOWLEDGE], 'an empty knowledge base': [KNOWLEDGE, { knowledge: [] }] };
  for (const [name, [screen, options]] of Object.entries(SCREENS)) {
    for (const locale of ['en-US', 'zh-CN']) {
      test(`${name}, ${locale}`, async ({ page }) => {
        await open(page, screen, { ...options, locale });
        for (const size of [{ width: 1440, height: 900 }, { width: 1024, height: 640 }, { width: 390, height: 844 }]) {
          await page.setViewportSize(size);
          await expect(screen.ready(page)).toBeVisible();
          await test.step(`${size.width} wide`, () => expect(() => expectFits(page.locator('.main'))).toPass({ timeout: 4000 }));
        }
      });
    }
  }
});

test('pointing at a group chat moves nothing in its row', async ({ page }) => {
  await open(page, GROUPS);
  const row = GROUPS.ready(page);
  // The words' own column too: buttons that came in beside it cut them shorter.
  const words = row.locator(':scope > div').first();
  const width = () => words.evaluate((el) => el.getBoundingClientRect().width);
  const before = await width();
  await expectStill(page, { row, words, next: page.getByTestId('group-chat-row').nth(1) }, () => row.hover());
  expect(await width(), "the words' width").toBe(before);
});

test.describe('on a wide touch screen', () => {
  test.use({ hasTouch: true, isMobile: true, viewport: { width: 1180, height: 820 } });

  test("a group chat's actions show, and answer a tap", async ({ page }) => {
    await open(page, GROUPS);
    const strip = GROUPS.ready(page).locator('.gallery-row-actions');
    // Nothing points at the row, so nothing brings them out.
    await expect(strip).toHaveCSS('opacity', '1');
    await expect(strip).toHaveCSS('pointer-events', 'auto');
    await strip.getByRole('button').last().click({ trial: true, timeout: 3000 });
    await expectFits(page.locator('.main'));
  });
});

test('a drive arrives in its final shape', async ({ page }) => {
  let answer;
  const held = new Promise((resolve) => { answer = resolve; });
  const entries = sharedSpaces()['GET /drive/*/entries'];
  await open(page, { ...DRIVE, ready: () => page.locator('.drive-title') }, {}, {
    'GET /drive/*/entries': async (route) => { await held; await route.fulfill({ json: entries }); },
  });
  await expectStill(page, { title: page.locator('.drive-title') }, async () => {
    answer();
    await expect(DRIVE.ready(page)).toBeVisible();
  });
});

test('a drive and a knowledge base share one frame', async ({ page }) => {
  await open(page, DRIVE);
  const title = page.locator('.drive-title');
  const drive = await title.boundingBox();
  await page.goto(KNOWLEDGE.url);
  await expect(page.getByRole('heading', { level: 1 })).toContainText('Northwind');
  const knowledge = await title.boundingBox();
  expect([knowledge.x, knowledge.y, knowledge.height]).toEqual([drive.x, drive.y, drive.height]);
});

test('a refusal leaves the form where it was', async ({ page }) => {
  await open(page, GROUPS, {}, {
    'POST /threads/group': (route) => route.fulfill({ status: 500, json: { detail: 'Nothing was made. Try again in a moment.' } }),
  });
  await page.getByRole('button', { name: 'New group chat' }).click();
  const dialog = page.getByRole('dialog');
  await expect(dialog).toBeVisible();
  const field = dialog.locator('input').first();
  await field.fill('Earnings week');
  // The buttons are compared at rest: while it sends, Create says so in a longer word.
  const buttons = () => dialog.locator('[data-slot=dialog-buttons] button').evaluateAll((all) => all.map((b) => {
    const { left, top, width } = b.getBoundingClientRect();
    return [left, top, width].map(Math.round);
  }));
  await dialog.locator('[data-slot=dialog-buttons] button').last().hover({ trial: true });
  await page.evaluate(() => document.fonts.ready);
  const before = await buttons();
  await expectStill(page, { title: dialog.locator('[data-slot=dialog-title]'), field }, async () => {
    await dialog.locator('[data-slot=dialog-buttons] button, [data-slot=dialog-footer] button').last().click();
    await expect(dialog.getByRole('alert')).toBeVisible();
  });
  expect(await buttons()).toEqual(before);
  await expectFits(dialog, { whole: true });
});

test.describe("a PC's limits, in the app on it", () => {
  const LIMITS = { memory_gb: null, cores: null };
  const pc = {
    computer_id: 'c-1', user_id: 'local-dev-user', kind: 'ssh', name: 'Trading floor PC 交易室电脑', status: 'running',
    is_primary: true, workspace_count: 1, provider_ref: 'm-1', root_dir: '/home/agent/langalpha', files_backup: true, disk: null,
    ssh: {
      host: 'trading-floor', username: 'agent', port: 22, helper: true, tunnel: true, tunnel_connected: true, fingerprint: 'SHA256:pc',
      os: 'Linux', arch: 'x86_64', distro: 'Windows 11 Pro', cpu: 'AMD Ryzen 9 9950X3D2 16-Core Processor', cores: 32,
      memory_bytes: 46 * 2 ** 30, limits: LIMITS,
    },
  };

  /** The System details of a PC, in the desktop app running on it. */
  async function openSystem(page, locale) {
    await page.addInitScript(() => {
      const later = (value, ms) => new Promise((done) => { setTimeout(() => done(value), ms); });
      window.langalphaDesktop = {
        platform: 'win32',
        onRemoteControlProgress: () => () => {},
        enableRemoteControl: () => later(null, 0),
        disableRemoteControl: () => later(null, 0),
        getRemoteControl: () => later({ supported: true, enabled: true, running: true, fingerprint: 'SHA256:pc' }, 0),
        getLinuxMemory: () => later({ total: 94, least: 4, most: 90, share: null }, 0),
        setLinuxMemory: () => later({ ok: true }, 400),
      };
    });
    let limits = LIMITS;
    await open(page, { url: '/settings?tab=computers&computer=c-1', ready: () => page.locator('[data-open=system]') }, { locale }, {
      'GET /computers': (route) => route.fulfill({ json: { computers: [{ ...pc, ssh: { ...pc.ssh, limits } }] } }),
      'GET /computers/providers': { providers: [] },
      'PATCH /computers/c-1/ssh/limits': (route) => { limits = { ...limits, ...route.request().postDataJSON() }; return route.fulfill({ json: limits }); },
    });
    await page.locator('[data-open=system]').click();
    const menus = page.locator('.computer-details-limits select');
    await expect(menus).toHaveCount(3);
    return menus;
  }

  for (const locale of ['en-US', 'zh-CN']) {
    test(`fit their box, ${locale}`, async ({ page }) => {
      await openSystem(page, locale);
      for (const size of [{ width: 1440, height: 900 }, { width: 1024, height: 640 }, { width: 390, height: 844 }]) {
        await page.setViewportSize(size);
        await test.step(`${size.width} wide`, () => expect(() => expectFits(page.locator('.main'))).toPass({ timeout: 4000 }));
      }
    });

    test(`stay where they are as one is changed, ${locale}`, async ({ page }) => {
      const menus = await openSystem(page, locale);
      const [memory, cores, share] = [0, 1, 2].map((n) => menus.nth(n));
      const end = page.locator('.computer-details-limits').last();
      await expectStill(page, { memory, cores, share, end }, () => memory.selectOption('24'));
      await expect(memory).toHaveValue('24');
      await expectStill(page, { memory, cores, share, end }, () => share.selectOption('64'), { settle: 900 });
    });
  }
});
