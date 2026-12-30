import { configureSSE, expect, mockAPI, releaseSSE, resetMockServer, test } from './fixtures.js';
import { TH, WS, chatViewOverrides, replayNothing } from './helpers/chatScenario.js';
import { sampleFrames, stopSampling } from './helpers/frameProbe.js';
import { sampleThread, sseEvents } from './helpers/mockResponses.js';

test.beforeEach(async ({ page }) => {
  await resetMockServer();
  const bot = {
    bot_id: 'b1', thread_id: TH, thread_workspace_id: WS, name: 'Sprout', handle: 'sprout',
    description: 'Research briefs', reach: 'all', workspace_id: null, conversation: null,
    settings: { avatar: { kind: 'character', kit: 'standard', shape: 'pebble', eyes: 'dots', hue: 'ochre', accessory: 'sprout', face: true } },
  };
  await mockAPI(page, {
    ...chatViewOverrides({ threads: [sampleThread({ bot_role: 'conversation', bot_id: bot.bot_id, title: bot.name })] }),
    'GET /features': { features: [{ key: 'bots', enabled: true }] },
    'GET /bots': { bots: [bot] },
  });
  await replayNothing();
  // The page load can outlast an assertion's wait on a slow CPU, so it is
  // waited for here rather than by whichever check a test makes first.
  await Promise.all([
    page.waitForEvent('requestfinished', (request) => request.url().includes(`/threads/${TH}/messages/replay`)),
    page.goto(`/chat/t/${TH}`),
  ]);
  // Disabled until the history is drawn, and focus() does not wait for that.
  await expect(page.locator('[data-handoff="composer"] textarea')).toBeEnabled();
});

test('the idle bot looks across the chat even beyond its button', async ({ page }) => {
  const bot = page.getByRole('button', { name: 'Pat Sprout' });
  const gazeX = () => bot.locator('.bc-ey').evaluate(el => parseFloat(getComputedStyle(el).translate));
  await bot.hover();
  const rect = await bot.boundingBox();
  const x = rect.x + rect.width / 2;
  const y = rect.y + rect.height / 2;
  await page.mouse.move(x - 260, y);
  await expect.poll(gazeX).toBeLessThan(-5);
  await page.mouse.move(x + 260, y);
  await expect.poll(gazeX).toBeGreaterThan(5);
  await page.emulateMedia({ reducedMotion: 'reduce' });
  await expect(bot.locator('.bc-ey')).toHaveCSS('translate', 'none');
});

test('hover only enlarges the avatar, clicking the name opens settings and copy actions', async ({ page }) => {
  const bar = page.locator('[data-handoff="header"]');
  const avatar = bar.getByRole('button', { name: 'Pat Sprout' });
  const drawing = avatar.getByTestId('bot-character');
  const options = page.getByRole('dialog', { name: 'Options for Sprout' });
  const input = page.locator('[data-handoff="composer"] textarea');
  await input.focus();
  await expect(avatar).toBeVisible();
  const before = await drawing.boundingBox();
  await avatar.hover();
  await expect.poll(async () => (await drawing.boundingBox()).width).toBeGreaterThan(before.width);
  expect((await avatar.boundingBox()).width).toBe(before.width);
  await expect(input).toBeFocused();
  await expect(options).toBeHidden();
  await avatar.click();
  await expect(avatar).toHaveAttribute('data-reaction', 'smile');
  await expect(options).toBeHidden();
  await bar.getByRole('button', { name: 'Sprout', exact: true }).click();
  await expect(options.getByText('@sprout')).toBeVisible();
  await expect(options.getByRole('button', { name: 'Copy handle' })).toBeVisible();
  await options.getByRole('link', { name: 'Bot settings' }).click();
  await expect(page).toHaveURL(/\/chat\/bots\/b1$/);
});

test('the tenth consecutive pat tumbles onto the composer', async ({ page }) => {
  const avatar = page.getByRole('button', { name: 'Pat Sprout' });
  const header = page.locator('[data-handoff="header"]');
  await avatar.hover();
  const { x, y, width, height } = await avatar.boundingBox();
  for (let i = 0; i < 9; i++) await page.mouse.click(x + width / 2, y + height / 2);
  await expect(header.getByTestId('bot-avatar')).toBeVisible();
  await page.mouse.click(x + width / 2, y + height / 2);
  await expect(page.locator('[data-bot-flight]')).toBeVisible();
  await expect(avatar).toHaveAttribute('data-perched', '');
  await expect(avatar).toHaveCSS('opacity', '1');
  const landed = await avatar.boundingBox();
  expect(landed.y).toBeGreaterThan(y + height);
  expect(landed.y + landed.height).toBeLessThan((await page.locator('[data-handoff="composer"] textarea').boundingBox()).y);
});

test('keyboard focus follows the character and changing motion preferences ends a flight', async ({ page }) => {
  const avatar = page.getByRole('button', { name: 'Pat Sprout' });
  await avatar.focus();
  for (let i = 0; i < 10; i++) await page.keyboard.press('Enter');
  const flight = page.locator('[data-bot-flight]');
  // Freeze the flight so its own finish cannot satisfy this assertion.
  await flight.evaluate(el => el.getAnimations()[0].pause());
  await page.emulateMedia({ reducedMotion: 'reduce' });
  await expect(flight).toHaveCount(0);
  await expect(avatar).toHaveAttribute('data-perched', '');
  await expect(avatar).toBeFocused();
  const recall = page.getByRole('button', { name: 'Bring Sprout back to the header' });
  await recall.press('Space');
  await expect(avatar).toBeFocused();
  await expect(recall).toHaveCount(0);
});

test('pulls the bot out of the centered header and brings it home both ways', async ({ page }) => {
  const bar = page.locator('[data-handoff="header"]');
  const bot = bar.getByRole('button', { name: 'Pat Sprout' });
  const away = page.locator('[data-roaming]');
  const recall = bar.getByRole('button', { name: 'Bring Sprout back to the header' });
  const welcome = page.getByTestId('bot-chat-empty');
  await expect(welcome).toBeVisible();
  await expect(welcome.getByTestId('bot-avatar')).toHaveCount(0);
  await expect(page.getByRole('button', { name: 'Pat Sprout' })).toHaveCount(1);
  await expect(bot).toBeVisible();
  const header = await bar.boundingBox();
  const title = await bar.locator('[data-bot-title]').boundingBox();
  expect(Math.abs(title.x + title.width / 2 - header.x - header.width / 2)).toBeLessThan(1);
  const x = header.x + header.width * 0.75;
  const y = header.y + 245;
  await bot.hover();
  await page.mouse.down();
  await page.mouse.move(x, y, { steps: 8 });
  await page.mouse.up();
  await expect(away).toHaveCSS('opacity', '1');
  await expect(bot).toHaveCount(0);
  const landed = await away.boundingBox();
  expect(Math.abs(landed.x + landed.width / 2 - x)).toBeLessThan(2);
  expect(Math.abs(landed.y + landed.height / 2 - y)).toBeLessThan(2);
  await away.click();
  await expect(away).toHaveAttribute('data-reaction', 'smile');
  await away.dragTo(recall);
  await expect(bot).toHaveCSS('opacity', '1');
  await expect(recall).toHaveCount(0);

  const input = page.locator('[data-handoff="composer"] textarea');
  await bot.dragTo(input);
  await expect(away).toHaveCSS('opacity', '1');
  const beforeGrowth = await away.boundingBox();
  await input.fill('One\nTwo\nThree\nFour\nFive');
  await expect(away.getByTestId('bot-character')).toHaveAttribute('data-state', 'listening');
  // ResizeObserver publishes the new composer height after the input event.
  await expect.poll(() => away.evaluate((el, previousTop) => {
    const bot = el.getBoundingClientRect();
    const composer = document.querySelector('[data-handoff="composer"] textarea').getBoundingClientRect();
    return bot.top < previousTop && bot.bottom < composer.top;
  }, beforeGrowth.y)).toBe(true);
  await sampleFrames(page, () => ({
    home: !document.querySelector('[data-bot-flight]') &&
      document.querySelector('[data-bot-title] .bot-ch')?.getBoundingClientRect().width,
  }));
  await recall.click();
  await expect(bot).toHaveCSS('opacity', '1');
  await expect(away).toHaveCount(0);
  await expect.poll(async () => (await bot.getByTestId('bot-character').boundingBox()).width).toBeGreaterThan(39);
  const frames = await stopSampling(page);
  expect(frames.some(({ home }) => home && home < 38)).toBe(true);
});

test('stays above the composer on send and keeps working through a pat', async ({ page }) => {
  await configureSSE({
    method: 'POST', path: `/api/v1/threads/${TH}/messages`, delay: 20,
    events: [
      { event: 'metadata', data: { thread_id: TH, run_id: 'r1' } },
      sseEvents.toolCalls([{ name: 'WebSearch', args: { query: 'solar' }, id: 'search' }]),
      sseEvents.finishToolCalls(),
      { ...sseEvents.toolCallResult('search', 'Results'), holdUntil: 'read' },
      sseEvents.toolCalls([{ name: 'WebFetch', args: { url: 'https://example.com' }, id: 'fetch' }]),
      sseEvents.finishToolCalls(),
      { ...sseEvents.toolCallResult('fetch', 'Page'), holdUntil: 'answer' },
      sseEvents.messageChunk('Here is the brief.'),
      { ...sseEvents.finishStop(), holdUntil: 'finish' },
      { event: 'run_end', data: { thread_id: TH, run_id: 'r1', outcome: 'success' } },
    ],
  });
  const composer = page.locator('[data-handoff="composer"]');
  const avatar = page.getByRole('button', { name: 'Pat Sprout' });
  // Read at the flight's midpoint, whichever frame it is: a slow machine may
  // draw none while the character is between its two sizes.
  await sampleFrames(page, () => {
    const el = document.querySelector('[data-bot-flight]');
    const flight = el?.getAnimations()[0];
    if (!flight) return {};
    const now = flight.currentTime;
    flight.currentTime = flight.effect.getTiming().duration / 2;
    const { width } = el.getBoundingClientRect();
    flight.currentTime = now;
    return { width };
  });
  await avatar.dragTo(composer.locator('textarea'));
  await expect(page.locator('[data-bot-flight]')).toHaveCount(0);
  // The same flight grows the header character to its full size.
  const frames = await stopSampling(page);
  expect(frames.some(({ width }) => width > 54 && width < 62)).toBe(true);
  await expect(avatar).toHaveAttribute('data-perched', '');
  await composer.locator('textarea').fill('Research solar energy');
  await expect(avatar.getByTestId('bot-character')).toHaveAttribute('data-state', 'listening');
  await page.getByRole('button', { name: 'Send message', exact: true }).click();
  await expect(avatar).toHaveCount(1);
  await expect(avatar).toHaveAttribute('data-perched', '');
  const character = avatar.getByTestId('bot-character');
  await expect(character).toHaveAttribute('data-state', 'searching');
  await avatar.click();
  await expect(avatar).toHaveAttribute('data-reaction', 'smile');
  await expect(character).toHaveAttribute('data-state', 'searching');
  await releaseSSE('read');
  await expect(character).toHaveAttribute('data-state', 'reading');
  // A reply remains active even when there is no typewriter animation.
  await page.emulateMedia({ reducedMotion: 'reduce' });
  await releaseSSE('answer');
  await expect(character).toHaveAttribute('data-state', 'speaking');
  await releaseSSE('finish');
  await expect(character).toHaveAttribute('data-state', 'done');
  await expect(character).toHaveAttribute('data-state', 'idle');
});

test.describe('tablet', () => {
  test.use({ hasTouch: true, isMobile: true, viewport: { width: 900, height: 820 } });

  test('the name and adjacent menu actions each own a full touch target', async ({ page }) => {
    const name = page.locator('[data-bot-title]').getByRole('button', { name: 'Sprout', exact: true });
    const { x, y, width, height } = await name.boundingBox();
    await page.touchscreen.tap(x + width / 2, y + height / 2 - 21);
    const menu = page.getByRole('dialog', { name: 'Options for Sprout' });
    await expect(menu).toBeVisible();
    for (const action of [menu.getByRole('link', { name: 'Bot settings' }), menu.getByRole('button', { name: 'Copy handle' })]) {
      await expect.poll(() => action.evaluate(el => {
        const rect = el.getBoundingClientRect();
        return [-21, 21].every(dy => el.contains(document.elementFromPoint(rect.x + rect.width / 2, rect.y + rect.height / 2 + dy)));
      })).toBe(true);
    }
  });
});

test.describe('touch', () => {
  test.use({ hasTouch: true, isMobile: true, viewport: { width: 390, height: 800 }, reducedMotion: 'reduce' });

  test('three pats bloom even with motion off', async ({ page }) => {
    const bot = page.getByRole('button', { name: 'Pat Sprout' });
    for (let i = 0; i < 3; i++) await bot.tap();
    await expect(bot.locator('.bc-flower')).toBeVisible();
    expect(await bot.evaluate((el) => el.getAnimations({ subtree: true }).length)).toBe(0);
    await bot.dragTo(page.locator('[data-handoff="composer"] textarea'));
    await expect(page.locator('[data-perched]')).toBeVisible();
    await expect(page.locator('[data-bot-flight]')).toHaveCount(0);
  });
});
