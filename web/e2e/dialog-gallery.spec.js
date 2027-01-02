/**
 * Every form and confirmation of the app, in its tallest state, fits
 * (DESIGN.md § Dialogs): on a laptop with nothing to scroll, on a short window
 * and a phone with its title and buttons in view, in English and in Chinese.
 *
 * The dialogs are the real components over fixtures, from the dev-only gallery
 * (src/components/ui/__preview__/dialogCases.tsx). Add a new dialog there and
 * it is measured here.
 */
import fs from 'node:fs';
import { test, expect } from './fixtures.js';
import { expectFits, expectStill } from './helpers/layout.js';

const source = fs.readFileSync(new URL('../src/components/ui/__preview__/dialogCases.tsx', import.meta.url), 'utf8');
const CASES = [...source.matchAll(/^ {2}'?([\w-]+)'?: \['(confirm|form|viewer)'/gm)].map(([, id, kind]) => ({ id, kind }));

// `whole`: a laptop shows a form or a confirmation without scrolling.
const LAPTOP = { name: 'laptop', width: 1280, height: 720, whole: true };
// Where a dialog held at the top of the window would stand far from its middle.
const TALL = { width: 2560, height: 1300 };
const SHORT = { name: 'short window', width: 1024, height: 560, whole: false };
const PHONE = { name: 'phone', width: 390, height: 844, whole: false };
const SMALL_PHONE = { name: 'small phone', width: 390, height: 568, whole: false };

/** What a case needs pressed before it is at its tallest. */
const primary = (page) => page.getByTestId('mcp-import-primary');
const nameTheBot = async (page) => {
  await page.locator('textarea').first().fill('Follows memory pricing and tells me when the spot price moves more than 3%');
  await page.getByRole('button', { name: /^(Next|Continue|下一步|继续)$/ }).click();
  await expect(page.locator('[data-name-picks]')).toBeVisible();
};
const refuse = (textarea) => async (page) => {
  await page.locator('textarea').first().fill(textarea);
  await page.locator('[data-slot=dialog-buttons] button').last().click();
  await expect(page.locator('[data-slot=dialog-message]')).toBeVisible();
};
const askToMove = async (page, shows) => {
  await page.locator('[role=dialog] button[aria-haspopup=listbox]').click();
  await page.locator('[role=option]:not([aria-disabled=true])').last().click();
  await page.locator('[data-slot=dialog-footer] button').last().click();
  await expect(page.locator(shows).first()).toBeVisible();
};
const pickSource = (page) => page.locator('[role=option]').first().click();
const STEPS = {
  'claude-code-token': async (page) => {
    const form = dialog(page);
    await form.locator('section button').first().click();
    await expect(form.locator('input[type=password]:visible')).toHaveCount(1);
    await form.locator('button[aria-expanded=false][aria-controls]').click();
    await expect(form.locator('input[type=password]:visible')).toHaveCount(2);
  },
  'publish-update-refused': async (page) => {
    await page.locator('[data-slot=dialog-buttons] button').last().click();
    await expect(page.locator('[data-slot=dialog-message]')).toBeVisible();
  },
  'publish-from-base': pickSource,
  'publish-from-base-form': async (page) => {
    await pickSource(page);
    await page.locator('[data-slot=dialog-buttons] button:visible').last().click();
    await expect(page.locator('textarea')).toBeVisible();
  },
  'move-workspace-refused': async (page) => {
    await page.locator('[data-slot=dialog-footer] button').last().click();
    await expect(page.locator('[data-slot=dialog-message] li')).toHaveCount(4);
  },
  'move-computer': (page) => expect(page.locator('[role=dialog] button[aria-haspopup=listbox]')).toBeVisible(),
  'move-computer-refused': (page) => askToMove(page, '[data-slot=dialog-message]'),
  'move-computer-running': (page) => askToMove(page, '[role=dialog] li'),
  'move-computer-report': (page) => expect(page.locator('[data-slot=dialog-message]')).toBeVisible(),
  // The case is only worth measuring with its refusal on show.
  'mcp-server-remote': (page) => expect(page.locator('[data-slot=dialog-message]')).toBeVisible(),
  'report-refused': refuse('The second chart is empty'),
  'thumb-down-sent-refused': refuse('It happened again'),
  'mcp-import-result': async (page) => {
    await primary(page).click();
    await expect(page.locator('[data-testid^="mcp-import-row"]').first()).toBeVisible();
  },
  'import-env-preview': async (page) => {
    await page.locator('textarea').fill('A=1');
    await page.locator('[data-slot=dialog-footer] button, [data-slot=dialog-buttons] button').last().click();
  },
  'remove-computer-delete': async (page) => {
    await page.getByTestId('remove-computer-move').getByRole('radio').last().check({ force: true });
  },
  'create-bot-named': nameTheBot,
  'create-bot-shared': nameTheBot,
  'create-bot-name-options': async (page) => {
    await nameTheBot(page);
    await page.locator('[aria-expanded=false][aria-controls]').first().click();
  },
};

/** Pressing a row of theirs is what they are for, so they have no buttons of their own. */
const NO_BUTTONS = ['watchlist-item', 'portfolio-holding', 'claude-code-token'];

/** Everything in it that scrolls, at `part` of its way: 0 its start, 1 its end. */
const scrollTo = (locator, part) => locator.evaluate((root, part) => {
  for (const el of [root, ...root.querySelectorAll('*')]) if (el.scrollHeight > el.clientHeight + 1) el.scrollTop = part * (el.scrollHeight - el.clientHeight);
}, part);

/** Its height has stopped changing. */
const expectAtRest = (locator) => expect(async () => {
  const height = async () => (await locator.boundingBox()).height;
  const before = await height();
  await locator.page().waitForTimeout(120);
  expect(await height()).toBe(before);
}).toPass({ timeout: 4000 });

const dialog = (page) => page.locator('[role=dialog], [role=alertdialog]').last();

test('the gallery is read', () => {
  expect(CASES.length).toBeGreaterThan(50);
});

for (const { id, kind } of CASES) {
  test(`${id} fits`, async ({ page }) => {
    await page.emulateMedia({ reducedMotion: 'reduce' });
    for (const [locale, first, ...then] of [['en-US', LAPTOP, SHORT], ['en-US', PHONE, SMALL_PHONE], ['zh-CN', LAPTOP, SHORT], ['zh-CN', PHONE, SMALL_PHONE]]) {
      // Opened at the size: a dialog keeps the layout it opened in.
      await page.setViewportSize({ width: first.width, height: first.height });
      await page.goto(`/dialogs-preview.html?case=${id}&locale=${locale}`);
      await expect(dialog(page)).toBeVisible();
      await STEPS[id]?.(page);
      if (kind !== 'viewer') {
        // What is measured below is there to measure.
        await expect(dialog(page).locator('[data-slot=dialog-title]')).toBeVisible();
        if (!NO_BUTTONS.includes(id)) await expect(dialog(page).locator('[data-slot=dialog-footer] button:visible, [data-slot=dialog-buttons] button:visible').first()).toBeVisible();
      }
      for (const { name, width, height, whole } of [first, ...then]) {
        await page.setViewportSize({ width, height });
        await test.step(`${locale}, ${name}`, async () => {
          // Retried while the panel settles on its measured height.
          await expect(async () => {
            // Its title and buttons stay as the body scrolls between them.
            for (const part of [0, 0.5, 1]) {
              await scrollTo(dialog(page), part);
              await expectFits(dialog(page), { whole: whole && kind !== 'viewer' });
            }
          }).toPass({ timeout: 4000 });
        });
      }
    }
  });
}

test('on a tall window a dialog stands near the middle', async ({ page }) => {
  await page.emulateMedia({ reducedMotion: 'reduce' });
  await page.setViewportSize({ width: TALL.width, height: TALL.height });
  // One held by its top edge, one centred, one of the shared Dialog.
  for (const id of ['move-computer', 'move-workspace', 'delete-workspace']) {
    await page.goto(`/dialogs-preview.html?case=${id}&locale=en-US`);
    await expect(dialog(page)).toBeVisible();
    await expect(async () => {
      const { y, height } = await dialog(page).boundingBox();
      expect(y, id).toBeGreaterThan(TALL.height * 0.2);
      expect(y + height, id).toBeLessThan(TALL.height * 0.8);
    }).toPass({ timeout: 4000 });
  }
});

test('chatgpt-setup keeps the dialog and connection field still across routes', async ({ page }) => {
  await page.setViewportSize({ width: LAPTOP.width, height: LAPTOP.height });
  await page.goto('/dialogs-preview.html?case=chatgpt-setup');
  const panel = dialog(page);
  const connection = panel.locator('button[aria-haspopup=listbox]');
  await expect(connection).toBeVisible();
  await expectStill(page, { panel, connection }, async () => {
    for (const index of [2, 1, 0]) {
      await connection.click();
      await page.getByRole('option').nth(index).click();
      await expectFits(panel, { whole: true });
    }
  });
});

test('opening a fold in a form leaves its button where it was', async ({ page }) => {
  await page.goto('/dialogs-preview.html?case=mcp-server-add');
  const fold = page.getByTestId('mcp-advanced-toggle');
  await expect(fold).toBeVisible();
  await fold.scrollIntoViewIfNeeded();
  await expectStill(page, { fold, title: page.locator('[data-slot=dialog-title]') }, () => fold.click());
});

test('a centred dialog keeps its title and its place while what it holds grows', async ({ page }) => {
  await page.goto('/dialogs-preview.html?case=mcp-import-result');
  const title = page.locator('[data-slot=dialog-title]');
  await expectStill(page, { title }, async () => {
    await STEPS['mcp-import-result'](page);
  });
});

test('the buttons stay on the bottom edge and the title stays put on every frame of a dialog growing', async ({ page }) => {
  await page.setViewportSize({ width: LAPTOP.width, height: LAPTOP.height });
  await page.goto('/dialogs-preview.html?case=mcp-import-result');
  await expect(dialog(page)).toBeVisible();
  await expect(primary(page)).toBeVisible();
  await expectAtRest(dialog(page));
  await dialog(page).evaluate((panel) => {
    const footer = panel.querySelector('[data-slot=dialog-footer]');
    const title = panel.querySelector('[data-slot=dialog-title]');
    window.__frames = [];
    // As painted: the panel answers a resize after the frame's own callbacks ran.
    const painted = new MessageChannel();
    painted.port1.onmessage = () => {
      const box = panel.getBoundingClientRect();
      window.__frames.push({ height: box.height, title: title.getBoundingClientRect().top, off: box.bottom - footer.getBoundingClientRect().bottom });
      next();
    };
    const next = () => requestAnimationFrame(() => painted.port2.postMessage(null));
    next();
  });
  await STEPS['mcp-import-result'](page);
  await expectAtRest(dialog(page));
  const frames = await page.evaluate(() => window.__frames);
  const between = new Set(frames.map(({ height }) => Math.round(height)));
  // It did grow or shrink over several frames, or there was nothing to hold.
  expect(between.size).toBeGreaterThan(3);
  const spread = (values) => Math.max(...values) - Math.min(...values);
  expect(spread(frames.map((f) => f.title))).toBeLessThanOrEqual(1);
  expect(spread(frames.map((f) => f.off))).toBeLessThanOrEqual(1);
});

test('a sheet widened into a side panel while it was growing keeps its buttons on the edge', async ({ page }) => {
  await page.setViewportSize({ width: PHONE.width, height: PHONE.height });
  await page.goto('/dialogs-preview.html?case=mcp-server-add');
  const fold = page.getByTestId('mcp-advanced-toggle');
  await expect(fold).toBeVisible();
  await expectAtRest(dialog(page));
  // Held part way, however long the window takes to change.
  await dialog(page).locator('[data-slot=dialog-footer]').evaluate((footer) => { footer.style.translate = '0 -60px'; });
  await page.setViewportSize({ width: LAPTOP.width, height: LAPTOP.height });
  await expectAtRest(dialog(page));
  const [panel, footer] = [await dialog(page).boundingBox(), await dialog(page).locator('[data-slot=dialog-footer]').boundingBox()];
  expect(Math.abs(panel.y + panel.height - footer.y - footer.height)).toBeLessThanOrEqual(1);
});

for (const [open, narrowed] of [[LAPTOP, PHONE], [PHONE, LAPTOP]]) {
  test(`a form opened on a ${open.name} keeps what was typed at another width`, async ({ page }) => {
    await page.setViewportSize({ width: open.width, height: open.height });
    await page.goto('/dialogs-preview.html?case=publish-to-knowledge');
    const title = dialog(page).getByRole('textbox').first();
    await title.fill('Memory pricing, my own title');
    await page.setViewportSize({ width: narrowed.width, height: narrowed.height });
    await expect(title).toHaveValue('Memory pricing, my own title');
    await expect(title).toBeFocused();
    await expect(async () => expectFits(dialog(page))).toPass({ timeout: 4000 });
  });
}

for (const [open, turned] of [[LAPTOP, PHONE], [PHONE, LAPTOP]]) {
  test(`New bot opened on a ${open.name} keeps the field being typed in at another width`, async ({ page }) => {
    await page.setViewportSize({ width: open.width, height: open.height });
    await page.goto('/dialogs-preview.html?case=create-bot-named');
    await nameTheBot(page);
    const handle = page.locator('input').last();
    await handle.fill('memory-watch');
    await handle.evaluate((el) => { el.setSelectionRange(2, 6); window.__field = el; });
    await page.setViewportSize({ width: turned.width, height: turned.height });
    // Long enough for a remounted form to have taken focus back to its first field.
    await page.waitForTimeout(300);
    expect(await handle.evaluate((el) => [el === window.__field, el === document.activeElement, el.selectionStart, el.selectionEnd])).toEqual([true, true, 2, 6]);
    await expect(async () => expectFits(dialog(page))).toPass({ timeout: 4000 });
  });
}

for (const { name, width, height } of [LAPTOP, PHONE]) {
  test(`dragging a size moves nothing in its form, ${name}`, async ({ page }) => {
    await page.setViewportSize({ width, height });
    await page.goto('/dialogs-preview.html?case=change-size-untouched');
    const [cpu, memory, disk] = [0, 1, 2].map((i) => page.getByRole('slider').nth(i));
    await expect(disk).toBeVisible();
    await expectStill(page, { cpu, memory, disk, cancel: page.locator('[data-slot=dialog-footer] button').first() }, async () => {
      await cpu.press('ArrowRight');
      await memory.press('ArrowRight');
      await disk.press('ArrowRight');
    });
  });
}
