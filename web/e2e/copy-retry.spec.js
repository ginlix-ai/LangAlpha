/**
 * A copy file that failed to arrive loads the next time something asks for it.
 * Chromium before 156 keeps a failed module fetch for the life of the document
 * and never requests that URL again, so without lib/importAgain.ts a language
 * switch that failed once on a network blip failed every time after, until a
 * reload. A newer one does ask again, so here the file's own URL never answers.
 */
import { test, expect, mockAPI } from './fixtures.js';

// A Chinese catalog or namespace file: zh-CN-<hash>.js in a build,
// /src/locales/…/zh-CN.json on a dev server.
const ZH_COPY = /zh-CN[^/]*\.js(?:on)?(?:\?|$)/;
const SELECT = 'select:has(option[value="zh-CN"])';

test('a language switch that failed on a dropped file works when asked again', async ({ page }) => {
  await mockAPI(page);
  let lost = null;
  const asked = [];
  await page.route(ZH_COPY, (route) => {
    const { pathname, search } = new URL(route.request().url());
    asked.push(search);
    lost ??= pathname;
    if (pathname === lost && !search.includes('retry=')) return route.abort('connectionreset');
    return route.continue();
  });

  await page.goto('/settings?tab=general');
  await expect(page.locator(SELECT)).toBeVisible({ timeout: 15_000 });
  await page.waitForFunction(() => window.__LA_BOOTED__ === true);

  // The first switch loses one file, so the page keeps its language.
  await page.locator(SELECT).selectOption('zh-CN');
  await expect.poll(() => lost).not.toBeNull();
  test.skip(lost.endsWith('.json'), 'a dev server answers ?retry= with plain JSON, not a module');
  await page.waitForTimeout(500);
  await expect(page.locator(SELECT)).toHaveValue('en-US');

  // Asked again, the file is fetched under another URL and the switch goes through.
  await page.locator(SELECT).selectOption('zh-CN');
  await expect(page.locator(SELECT)).toHaveValue('zh-CN');
  expect(asked.some((search) => search.includes('retry='))).toBe(true);
});
