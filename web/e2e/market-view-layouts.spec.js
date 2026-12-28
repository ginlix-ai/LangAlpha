import { test, expect, mockAPI } from './fixtures.js';
import { WORKSPACE, switchTheme, bars, hasMagenta, sendLayoutQuestion } from './market-view-helpers.js';

async function usdPrice(output) {
  return Number((await output.textContent()).match(/^\$([\d.]+)$/)?.[1]);
}

test('resizing a divider only changes its neighbours and persists per layout', async ({ page }) => {
  const daily = Array.from({ length: 120 }, (_, i) => ({
    time: Date.UTC(2025, 0, i + 1, 16), open: 100 + i, high: 102 + i, low: 99 + i, close: 101 + i, volume: 1000,
  }));
  await mockAPI(page, {
    'GET /market-data/daily/stocks/AAPL': { data: daily },
    'GET /market-data/daily/stocks/QQQ': { data: daily },
    'GET /market-data/daily/stocks/MSFT': { data: daily },
  });
  await page.setViewportSize({ width: 1500, height: 1000 });
  const first = page.getByRole('separator', { name: /Resize row 1/ });
  const heights = () => page.locator('.layout-pane').evaluateAll(panes => panes.map(p => p.offsetHeight));
  const open = async layout => {
    await page.goto('/market?symbol=AAPL&layout=' + layout);
    await expect(first).toBeVisible({ timeout: 15000 });
  };
  await open('breakout-radar');
  const [a, b, c] = await heights();
  const { x, y, width, height } = await first.boundingBox();
  await page.mouse.move(x + width / 2, y + height / 2);
  await page.mouse.down();
  await page.mouse.move(x + width / 2, y + height / 2 - 64);
  await page.mouse.up();
  await expect.poll(heights).toEqual([a - 64, b + 64, c]);
  await open('peer-divergence');
  await expect.poll(heights).toEqual([a, b, c]);
  await open('breakout-radar');
  await expect.poll(heights).toEqual([a - 64, b + 64, c]);
  await first.press('ArrowDown');
  await expect.poll(heights).toEqual([a - 48, b + 48, c]);
  await first.dblclick();
  await expect.poll(heights).toEqual([a, b, c]);
  await page.reload();
  await expect(first).toBeVisible({ timeout: 15000 });
  await expect.poll(heights).toEqual([a, b, c]);
});

test('breakout period, opening window and volume profile stay independently editable on one pane', async ({ page }) => {
  const layout = {
    name: 'Composite', arrangement: 'stack', timeframe: '5min', sessions: 60, panels: ['opening-range'],
    panes: [{ symbol: '$symbol', study: 'breakout', period: 20, volumeOverlays: ['profile'] }],
  };
  const data = Array.from({ length: 40 }, (_, i) => ({
    time: Date.UTC(2026, 11, 1, 14, 30 + 5 * i), open: 1234.56, high: 1234.5678, low: 1234.5591, close: 1234.56, volume: 50,
  }));
  await page.clock.setFixedTime(new Date('2026-12-01T18:00:00Z'));
  await mockAPI(page, {
    'GET /users/me/market-layouts': [{ id: 'composite', revision: 1, layout }],
    'GET /market-data/intraday/stocks/AAPL': { data, display_decimals: 4 },
  });
  await page.goto('/market?symbol=AAPL&layout=composite');
  const button = name => page.getByRole('button', { name });
  await button(/Breakout period/).click({ timeout: 15000 });
  await page.getByRole('spinbutton', { name: /Breakout period/ }).fill('12');
  await button('Apply').click();
  await button(/Opening window/).click();
  await page.getByRole('menuitemradio', { name: '30m' }).click();
  await button(/Volume profile range/).click();
  await page.getByRole('menuitemradio', { name: 'Prior session' }).click();
  await expect(button(/Breakout period/)).toHaveText('Breakout (12)');
  await expect(button(/Opening window · 30m/)).toBeVisible();
  await expect(button(/Volume profile range · Prior session/)).toBeVisible();
  const opening = page.frameLocator('[data-panel=opening-range]').getByRole('button').first();
  await expect(opening).toHaveAccessibleName(/1234\.5678.*1234\.5591/);
});

test('Breakout radar edits one lookback and switches the comparison without changing the primary ticker', async ({ page }) => {
  const daily = Array.from({ length: 120 }, (_, i) => ({
    time: Date.UTC(2025, 0, i + 1, 16), open: 100 + i, high: 102 + i, low: 99 + i, close: 101 + i, volume: 1000,
  }));
  await mockAPI(page, {
    'GET /market-data/daily/stocks/AAPL': { data: daily },
    'GET /market-data/daily/stocks/QQQ': { data: daily },
    'GET /market-data/daily/stocks/SPY': { data: daily.map(bar => ({ ...bar, close: 100 })) },
    'GET /market-data/search/stocks': { results: [{ symbol: 'SPY', name: 'SPDR' }] },
  });
  await page.goto('/market?symbol=AAPL&layout=breakout-radar');
  const button = name => page.getByRole('button', { name });
  const relative = page.locator('.layout-pane output').nth(1);
  await expect(relative).toHaveText('0.00 pp', { timeout: 15000 });
  await button(/Breakout period/).click();
  const period = page.getByRole('spinbutton', { name: /Breakout period/ });
  await period.fill('201');
  await period.press('Enter');
  await expect(period).toBeVisible();
  await period.fill('35');
  await period.press('Enter');
  await expect(button(/Breakout period/)).toHaveText('Breakout (35)');
  await expect(button(/Relative return period/)).toHaveText('Relative return (20)');
  await button('Change benchmark, QQQ').click();
  await page.getByRole('dialog').getByRole('combobox').fill('SPY');
  await page.getByRole('option', { name: /SPY/ }).click();
  // Dismissing the picker can leave the crosshair on a historical bar.
  await page.mouse.move(0, 0);
  await expect(relative).toHaveText('10.00 pp');
  await expect(button(/Breakout period/)).toHaveText('Breakout (35)');
  await page.locator('.layout-preview').getByRole('button', { name: 'Reset' }).click();
  await expect(button(/Breakout period/)).toHaveText('Breakout (20)');
  await expect(relative).toHaveText('0.00 pp');
});

test('explicitly picking the substitute benchmark edits the built-in layout', async ({ page }) => {
  await mockAPI(page, {
    'GET /market-data/daily/stocks/QQQ': { data: bars },
    'GET /market-data/daily/stocks/SPY': { data: bars },
    'GET /market-data/search/stocks': { results: [{ symbol: 'SPY', name: 'SPDR' }] },
  });
  await page.goto('/market?symbol=QQQ&layout=breakout-radar');
  await page.getByRole('button', { name: 'Change benchmark, SPY' }).click();
  await expect(page.locator('.layout-preview')).toHaveCount(0);
  await page.getByRole('dialog').getByRole('combobox').fill('SPY');
  await page.getByRole('option', { name: /SPY/ }).click();
  await expect(page.locator('.layout-preview').getByRole('button', { name: 'Reset' })).toBeVisible();
});

test('a published grid follows Market View and switches back to the single chart', async ({ page }) => {
  const daily = Array.from({ length: 220 }, (_, i) => ({
    time: Date.UTC(2025, 0, i + 1, 16), open: 100 + i, high: 102 + i, low: 99 + i, close: 101 + i, volume: 1000,
  }));
  await mockAPI(page, {
    'GET /market-data/daily/stocks/AAPL': { data: daily },
    'GET /market-data/daily/stocks/SPY': { data: daily.map(bar => ({ ...bar, close: bar.close + 1 })) },
  });
  await page.addInitScript(() => Object.defineProperty(Crypto.prototype, 'randomUUID', { value: undefined }));
  await page.goto('/market?symbol=AAPL&layout=trend-vs-market&tf=1s');
  const panes = page.locator('.layout-pane');
  await expect(panes).toHaveCount(4, { timeout: 15000 });
  await expect(page).not.toHaveURL(/tf=1s/);
  await expect(panes.locator('.tv-lightweight-charts')).toHaveCount(4);
  await expect(panes.locator('a[href*="utm_medium=lwc-link"]')).toHaveCount(0);
  await expect(panes.nth(0)).toContainText('AAPL');
  await expect(panes.nth(1)).toContainText('SPY');
  await expect(panes.nth(1).locator('output')).toHaveText('$321.00');
  await expect(panes.nth(3).locator('output')).toHaveText('1.00');
  const auto = page.getByRole('button', { name: 'Auto', exact: true });
  await expect(auto).toHaveAttribute('aria-pressed', 'true');
  const price = panes.first().locator('output');
  const inspect = () => panes.first().locator('.layout-plot').hover({ position: { x: 30, y: 60 } });
  await inspect();
  await expect.poll(() => usdPrice(price)).toBeGreaterThan(220);
  await page.getByRole('button', { name: '6M', exact: true }).click();
  await inspect();
  await expect.poll(() => usdPrice(price)).toBeLessThan(220);
  await auto.click();
  await inspect();
  await expect.poll(() => usdPrice(price)).toBeGreaterThan(220);
  await page.getByRole('button', { name: 'Chart layouts' }).click();
  await page.getByRole('button', { name: 'Single chart' }).click();
  await expect(page.locator('.chart-indicators')).toContainText('MA20');
  await expect(page).not.toHaveURL(/layout=/);
});

test('layout prices keep the served precision on each axis and in the crosshair', async ({ page }) => {
  const bars = Array.from({ length: 100 }, (_, i) => ({
    time: Date.UTC(2025, 0, i + 1, 16), open: 1.0111, high: 1.0222, low: 1.0033, close: 1.0144, volume: 1000,
  }));
  await mockAPI(page, {
    'GET /market-data/daily/stocks/VOD.L': { data: bars, currency: 'GBP', display_decimals: 4, cache: { complete: true } },
    'GET /market-data/daily/stocks/SPY': { data: bars, currency: 'USD', display_decimals: 2 },
  });
  await page.addInitScript(() => {
    const fill = CanvasRenderingContext2D.prototype.fillText;
    window.priceLabels = {};
    CanvasRenderingContext2D.prototype.fillText = function (text, ...args) {
      const symbol = this.canvas.closest('.layout-candles')?.querySelector('header strong')?.textContent;
      if (symbol) (window.priceLabels[symbol] ??= new Set()).add(text);
      return fill.call(this, text, ...args);
    };
  });
  await page.goto('/market?symbol=VOD.L&layout=trend-vs-market');
  await expect(page.locator('.layout-candles output')).toHaveText(['£1.0144', '$1.01'], { timeout: 15000 });
  // The current-price label has its own formatter. Check another scale tick in each pane.
  const ticks = symbol => page.evaluate(key => [...(window.priceLabels[key] ?? [])], symbol);
  await expect.poll(() => ticks('VOD.L')).toEqual(expect.arrayContaining(['£1.0144', expect.stringMatching(/^£(?!1\.0144$)\d+\.\d{4}$/)]));
  await expect.poll(() => ticks('SPY')).toEqual(expect.arrayContaining(['$1.01', expect.stringMatching(/^\$(?!1\.01$)\d+\.\d{2}$/)]));
  await page.locator('.layout-plot').first().hover({ position: { x: 120, y: 80 } });
  await expect(page.locator('.layout-ohlc').first()).toContainText('O £1.0111 H £1.0222 L £1.0033 C £1.0144');
});

test('a drag and wheel zoom on different panes share a timeline and Latest restores Auto', async ({ page }) => {
  const daily = Array.from({ length: 320 }, (_, i) => ({
    time: Date.UTC(2025, 0, i + 1, 16), open: 100 + i, high: 102 + i, low: 99 + i, close: 101 + i, volume: 1000,
  }));
  await mockAPI(page, {
    'GET /market-data/daily/stocks/AAPL': { data: daily },
    'GET /market-data/daily/stocks/SPY': { data: daily },
  });
  await page.setViewportSize({ width: 1500, height: 920 });
  await page.goto('/market?symbol=AAPL&layout=trend-vs-market');
  const plots = page.locator('.layout-plot');
  const price = page.locator('.layout-pane output').first();
  const auto = page.getByRole('button', { name: 'Auto', exact: true });
  const inspect = async (pane, x = 55) => {
    await plots.nth(pane).hover({ position: { x, y: 60 } });
    return usdPrice(price);
  };
  await expect(price).toHaveText('$420.00', { timeout: 15000 });
  // Fractional grid columns can put the same CSS pixel on opposite sides
  // of a candle boundary. Compare each pane with its own Auto position.
  await expect.poll(() => inspect(1)).toBeLessThan(420);
  const initialRight = await inspect(1);
  const initialLeft = await inspect(0);
  const box = await plots.first().boundingBox();
  await page.mouse.down();
  await page.mouse.move(box.x + 215, box.y + 60, { steps: 12 });
  await page.mouse.up();
  await expect(auto).toHaveAttribute('aria-pressed', 'false');
  // Hover the same x in another pane to verify its scale actually moved.
  await expect.poll(() => inspect(1)).toBeLessThan(initialRight - 10);
  await expect(page.locator('.layout-ohlc')).toHaveCount(2);
  await expect.poll(() => plots.first().evaluate(el => el.style.getPropertyValue('--guide'))).toMatch(/px$/);
  const draggedLeft = await inspect(0);
  await page.mouse.move(0, 0);
  const original = await plots.first().locator('canvas').first().elementHandle();
  await switchTheme(page);
  await expect.poll(() => original.evaluate(el => el.isConnected)).toBe(false);
  await expect.poll(() => inspect(0)).toBe(draggedLeft);
  await inspect(1, 230);
  await page.mouse.wheel(0, -450);
  await expect.poll(() => inspect(0)).toBeGreaterThan(draggedLeft);
  await page.locator('.history-return').click();
  await expect(auto).toHaveAttribute('aria-pressed', 'true');
  await expect.poll(() => inspect(1)).toBe(initialRight);
  await expect.poll(() => inspect(0)).toBe(initialLeft);
});

test('Sync can be disabled while a pane loads older sessions and re-enabled from that pane', async ({ page }) => {
  const bars = (start, length) => Array.from({ length }, (_, i) => ({
    time: Date.UTC(2025, 0, start + i + 1, 16), open: 400 + start + i, high: 402 + start + i,
    low: 399 + start + i, close: 401 + start + i, volume: 1000,
  }));
  const older = [];
  let release;
  const hold = new Promise(resolve => { release = resolve; });
  const daily = async route => {
    const url = new URL(route.request().url());
    const backfill = url.searchParams.get('to') === '2025-01-01';
    if (backfill) {
      older.push(url.pathname.split('/').at(-1));
      await hold;
    }
    const data = backfill ? bars(-240, 240).filter(bar => {
      const day = new Date(bar.time).toISOString().slice(0, 10);
      return day >= url.searchParams.get('from') && day <= url.searchParams.get('to');
    }) : bars(0, 220);
    return route.fulfill({ json: { data } });
  };
  await mockAPI(page, {
    'GET /market-data/daily/stocks/AAPL': daily,
    'GET /market-data/daily/stocks/SPY': daily,
  });
  await page.setViewportSize({ width: 1500, height: 920 });
  await page.goto('/market?symbol=AAPL&layout=trend-vs-market');
  const sync = page.getByRole('button', { name: 'Sync', exact: true });
  await expect(sync).toHaveAttribute('aria-pressed', 'true', { timeout: 15000 });
  const plots = page.locator('.layout-plot');
  const values = page.locator('.layout-pane output');
  const inspect = async (i, x = 40) => {
    await plots.nth(i).hover({ position: { x, y: 60 } });
    return usdPrice(values.nth(i));
  };
  await expect(values.first()).toHaveText('$620.00');
  await page.getByRole('button', { name: '6M', exact: true }).click();
  await expect.poll(() => inspect(1)).toBeLessThan(530);
  const pan = async () => {
    const box = await plots.first().boundingBox();
    await inspect(0);
    await page.mouse.down();
    await page.mouse.move(box.x + box.width * 0.75, box.y + 60, { steps: 12 });
    await page.mouse.up();
  };
  try {
    await pan();
    await expect.poll(() => [...older].sort()).toEqual(['AAPL', 'SPY']);
    await expect(plots.first().getByRole('status', { name: 'Loading earlier prices…' })).toBeVisible();
    // The words a slow read spells out beside the glyph, not the glyph's own
    // screen reader label, which carries the same text.
    await expect(plots.first().locator('[aria-hidden="true"]').getByText('Loading earlier prices…', { exact: true })).toBeVisible();
    await sync.click({ timeout: 3000 });
    await expect(sync).toHaveAttribute('aria-pressed', 'false');
  } finally {
    release();
  }
  await expect(page.getByRole('status', { name: 'Loading earlier prices…' })).toBeHidden();
  await expect.poll(() => inspect(0)).toBeLessThan(464);
  await expect(sync).toHaveAttribute('aria-pressed', 'false');
  await page.reload();
  await expect(sync).toHaveAttribute('aria-pressed', 'false', { timeout: 15000 });
  await expect(values.first()).toHaveText('$620.00');
  await expect.poll(() => inspect(1)).toBeLessThan(530);
  const fixed = await inspect(1);
  // The 63-session correlation warmup no longer consumes the price history.
  // Pan past the first native price (401), then inspect the backfill.
  await pan();
  await expect.poll(() => inspect(0)).toBeLessThan(464);
  await pan();
  await expect.poll(() => inspect(0)).toBeLessThan(401);
  const prior = await inspect(0);
  await expect.poll(() => inspect(1)).toBe(fixed);
  await inspect(0, 230);
  await page.mouse.wheel(0, -500);
  await expect.poll(() => inspect(0)).toBeGreaterThan(prior);
  await expect.poll(() => inspect(1)).toBe(fixed);
  // Without a crosshair each header reads its own rightmost visible bar.
  // A shared hover could otherwise make two different windows look synced.
  await sync.hover();
  await expect(values.nth(1)).toHaveText('$620.00');
  await expect(values.first()).not.toHaveText('$620.00');
  const rightmost = await values.first().textContent();
  await sync.click();
  await expect(values.nth(1)).toHaveText(rightmost);
  await expect(values.first()).toHaveText(rightmost);
  await expect.poll(() => inspect(1)).toBeLessThan(fixed);
});

test('HTML panels select historical candles and return to the latest price', async ({ page }) => {
  const daily = Array.from({ length: 365 }, (_, i) => ({
    time: Date.UTC(2025, 0, i + 1, 16), open: 100 + i, high: 102 + i, low: 99 + i, close: 101 + i, volume: 1000,
  }));
  await mockAPI(page, { 'GET /market-data/daily/stocks/AAPL': { data: daily } });
  await page.goto('/market?symbol=AAPL&layout=pattern-explorer');
  const frames = page.locator('.market-panel-frame');
  await expect(frames).toHaveCount(2, { timeout: 15000 });
  for (const frame of await frames.all()) await expect(frame).toHaveAttribute('sandbox', 'allow-scripts');
  const similar = frames.first().contentFrame();
  const monthly = frames.last().contentFrame();
  const price = page.locator('.layout-pane output');
  const reset = page.locator('.history-return');
  await expect(price).toHaveText('$465.00');
  await expect(similar.locator('#cases button').first()).toHaveAttribute('aria-pressed', 'false');
  const feb = monthly.getByRole('button', { name: /2025-02/ });
  await expect(feb).toHaveAttribute('aria-pressed', 'false');
  await feb.focus();
  await monthly.getByRole('button', { name: /2025-03/ }).hover();
  await expect(monthly.locator('#value')).toContainText('2025-03');
  await monthly.locator('header').hover();
  await expect(feb).toBeFocused();
  await expect(monthly.locator('#value')).toContainText('2025-02');
  await feb.click();
  await expect(feb).toHaveAttribute('aria-pressed', 'true');
  await expect(reset).toContainText('2025-02-01 – 2025-02-28');
  await expect(price).toHaveText('$159.00');
  await similar.getByRole('button', { name: '40', exact: true }).click();
  const match = similar.locator('#cases button').nth(1);
  const range = await match.getAttribute('title');
  await match.click();
  await expect(reset).toContainText(range.replace(' → ', ' – '));
  await expect(feb).toHaveAttribute('aria-pressed', 'false');
  const best = similar.locator('#cases button').first();
  await best.hover();
  await expect(best).toHaveAttribute('aria-pressed', 'false');
  await expect(match).toHaveAttribute('aria-pressed', 'true');
  const before = await best.getAttribute('title');
  const recent = similar.locator('svg polyline').last();
  const [recentColor, matchColor] = await similar.locator('.legend span').evaluateAll(
    labels => labels.map(label => getComputedStyle(label).color),
  );
  expect(recentColor).not.toBe(matchColor);
  await expect(recent).toHaveCSS('stroke', recentColor);
  await expect(similar.locator('svg polyline').nth(-2)).toHaveCSS('stroke', matchColor);
  const path = await recent.getAttribute('points');
  await frames.first().evaluate(frame => frame.contentWindow.postMessage({
    type: 'market:head', bar: { date: '2025-12-31', close: 9999 },
  }, '*'));
  await expect(recent).not.toHaveAttribute('points', path);
  await expect(best).toHaveAttribute('title', before);
  await reset.click();
  await expect(best).not.toHaveAttribute('title', before);
  await expect(best).toHaveAttribute('aria-pressed', 'false');
  await expect(price).toHaveText('$465.00');
  await expect(reset).toHaveCount(0);
});

test('a selected squeeze still fits after narrowing the chart', async ({ page }) => {
  const daily = Array.from({ length: 862 }, (_, i) => {
    const close = i < 839 ? 100 : 160;
    return { time: Date.UTC(2023, 6, i + 1, 16), open: close, high: close + 1, low: close - 1, close, volume: 1000 };
  });
  await mockAPI(page, { 'GET /market-data/daily/stocks/AAPL': { data: daily } });
  await page.setViewportSize({ width: 730, height: 880 });
  await page.goto('/market?symbol=AAPL&layout=squeeze-replay');
  const release = page.frameLocator('[data-panel=squeezes]').getByRole('button').first();
  await release.click();
  await expect(release).toHaveAttribute('aria-pressed', 'true');
  const spacing = () => page.locator('.layout-pane [data-spacing]').evaluate(el => Number(el.dataset.spacing));
  await expect.poll(spacing).toBeGreaterThan(0.49);
  await page.setViewportSize({ width: 390, height: 880 });
  await expect.poll(spacing).toBeLessThan(390 / 820);
  await expect(release).toHaveAttribute('aria-pressed', 'true');
});

test('built-in event rows replay one move or a full recovery and return to the latest close', async ({ page }) => {
  const closes = [...Array(21).fill(100), 50, ...Array(135).fill(75), 100, 110];
  const daily = closes.map((close, i) => ({
    time: Date.UTC(2026, 0, i + 1, 16), open: close, high: close + 1, low: close - 1, close, volume: i === 21 ? 3000 : 1000,
  }));
  await mockAPI(page, { 'GET /market-data/daily/stocks/AAPL': { data: daily } });
  await page.goto('/market?symbol=AAPL&layout=big-moves');
  const price = page.locator('.layout-pane output').first();
  const move = page.frameLocator('[data-panel=big-moves]').getByRole('button', { name: /2026-01-22/ });
  await expect(move).toHaveAccessibleName(/-50.0%.*3.00×.*\+50.0%/, { timeout: 15000 });
  await move.click();
  await expect(price).toHaveText('$50.00');
  await expect(move).toHaveAttribute('aria-pressed', 'true');
  await page.locator('.history-return').click();
  await expect(price).toHaveText('$110.00');
  await expect(move).toHaveAttribute('aria-pressed', 'false');
  // A new calendar has arrived but its replacement buttons have yet to render.
  expect(await move.evaluate(button => {
    window.dispatchEvent(new MessageEvent('message', {
      source: parent, data: { type: 'market:history', version: 100, dates: ['2026-09-01'] },
    }));
    button.click();
    return button.getAttribute('aria-pressed');
  })).toBe('false');
  await page.locator('.layout-switch').click();
  await page.locator('.layout-menu').getByRole('button', { name: /Drawdown replay/ }).click();
  const decline = page.frameLocator('[data-panel=drawdowns]').getByRole('button').first();
  await expect(decline).toHaveAccessibleName(/2026-01-21.*2026-01-22.*-50.0%.*136 sessions/);
  await decline.press('Enter');
  await expect(page.locator('.history-return')).toContainText('2026-01-21 – 2026-06-07');
  await expect(price).toHaveText('$100.00');
  await expect(page.locator('.layout-pane output').last()).toHaveText('0.00%');
  await page.locator('.history-return').click();
  await expect(price).toHaveText('$110.00');
});

test('similar periods omit undefined returns and recover after a zero live close', async ({ page }) => {
  await page.clock.install();
  // Only two historical endpoints qualify. The first has a zero denominator.
  const daily = bars.slice(0, 33).map((b, i) => i === 10 ? { ...b, close: 0, low: 0 } : b);
  let revision = 1;
  await mockAPI(page, {
    'GET /market-data/daily/stocks/AAPL': route => route.fulfill({ json: { data: daily, cache: { revision } } }),
  });
  await page.goto('/market?symbol=AAPL&layout=pattern-explorer');
  const frame = page.locator('[data-panel=similar-periods]');
  const panel = frame.contentFrame();
  const match = panel.locator('#cases button');
  await expect(match).toContainText('2026-07-12', { timeout: 15000 });
  await match.click();
  const update = close => frame.evaluate((f, close) => f.contentWindow.postMessage({
    type: 'market:head', bar: { date: '2026-08-02', close },
  }, '*'), close);
  await update(0);
  await expect(panel.locator('svg polyline')).toHaveCount(0);
  await expect(match).toBeHidden();
  await update(133);
  await expect(match).toBeVisible();
  await expect(match).toHaveAttribute('aria-pressed', 'true');
  await expect(panel.locator('svg polyline')).toHaveCount(2);

  // Rebuild the history while the latest close is zero. Only the host
  // knows which match to restore in the replacement frame.
  const original = await frame.elementHandle();
  revision++;
  daily[2] = { ...daily[2], close: 102 };
  daily[32] = { ...daily[32], close: 0, low: 0 };
  await page.clock.fastForward(61000);
  await expect.poll(() => original.evaluate(el => el.isConnected)).toBe(false);
  await expect(panel.locator('svg text')).toBeVisible();
  await expect(match).toBeHidden();
  daily[32] = bars[32];
  await page.clock.fastForward(61000);
  await expect(match).toContainText('2026-07-12');
  await expect(match).toBeVisible();
  await expect(match).toHaveAttribute('aria-pressed', 'true');
  await expect(panel.locator('svg polyline')).toHaveCount(2);
});

test('adaptive candle detail follows the pane width and keeps the month across mobile rotation', async ({ page }) => {
  const daily = Array.from({ length: 365 }, (_, i) => ({
    time: Date.UTC(2025, 0, i + 1, 16), open: 100 + i, high: 102 + i, low: 99 + i, close: 101 + i, volume: 1000,
  }));
  const layout = {
    name: 'Adaptive', arrangement: 'stack', sessions: 252,
    panes: [{ symbol: '$symbol', study: 'price', ma: [20, 50] }],
    panels: ['monthly-returns'],
    onSelect: { 'monthly-returns': { before: 'auto', after: 20, opacity: { after: 0.32 } } },
  };
  await mockAPI(page, {
    'GET /market-data/daily/stocks/AAPL': { data: daily },
    'GET /users/me/market-layouts': route => route.fulfill({ json: [{ id: 'adaptive', revision: 1, layout }] }),
  });
  await page.setViewportSize({ width: 2520, height: 1100 });
  await page.goto('/market?symbol=AAPL&layout=adaptive');
  const month = page.frameLocator('.market-panel-frame').getByRole('button', { name: /2025-05/ });
  await month.click({ timeout: 15000 });
  const spacing = async () => Number(await page.locator('.layout-plot').getAttribute('data-spacing'));
  await expect.poll(spacing).toBeCloseTo(14, 0);
  await page.setViewportSize({ width: 390, height: 850 });
  await expect(page.locator('.market-mobile-layout .history-return')).toContainText('2025-05');
  await expect(month).toHaveAttribute('aria-pressed', 'true');
  await expect.poll(spacing).toBeLessThan(9);
  await expect(page.locator('.layout-pane output')).toHaveText('$251.00');
  await page.setViewportSize({ width: 2520, height: 1100 });
  await expect.poll(spacing).toBeCloseTo(14, 0);
  await expect(month).toHaveAttribute('aria-pressed', 'true');
  await page.locator('.history-return').click();
  await expect(page.locator('.layout-pane output')).toHaveText('$465.00');
});

test('a personal preview opens beside charts, saves explicitly and keeps its address', async ({ page }) => {
  const daily = Array.from({ length: 320 }, (_, i) => ({
    time: Date.UTC(2025, 0, i + 1, 16), open: 100 + i, high: 102 + i, low: 99 + i, close: 101 + i, volume: 1000,
  }));
  const layout = {
    name: 'Momentum', arrangement: 'grid', sessions: 95, panels: ['monthly-returns'],
    panes: [{ study: 'price', symbol: '$symbol', ma: [20, 50] }, { study: 'rsi', symbol: '$symbol', period: 14 }],
  };
  let entry = { id: 'personal', updated_at: '2026-01-02T10:00:00Z', revision: 0, layout };
  let body;
  await mockAPI(page, {
    'GET /users/me/market-layouts': route => route.fulfill({ json: [{ id: 'future', layout: {} }, entry] }),
    'POST /users/me/market-layouts': route => {
      body = route.request().postDataJSON();
      entry = { ...entry, revision: 1 };
      return route.fulfill({ json: entry });
    },
    'GET /market-data/daily/stocks/AAPL': { data: daily },
  });
  await page.goto('/market?symbol=AAPL&layout=personal');
  await expect(page.locator('.layout-preview')).toContainText('Private preview', { timeout: 15000 });
  await expect(page.locator('.layout-pane output').nth(1)).toHaveText('100.00');
  await expect(page.locator('.layout-pane').first()).toContainText('MA50');
  await expect(page.locator('.market-panel-frame')).toHaveCount(1);
  expect(body).toBeUndefined();
  await page.getByRole('button', { name: 'Save layout' }).click();
  await expect(page.locator('.layout-preview')).toHaveCount(0);
  expect(body).toEqual({ layout, draft_id: entry.id, draft_updated_at: entry.updated_at });
  await page.getByRole('button', { name: '3M', exact: true }).click();
  await page.reload();
  await expect(page.locator('.layout-switch')).toContainText('Momentum', { timeout: 15000 });
  await expect(page.getByRole('button', { name: '3M', exact: true })).toHaveAttribute('aria-pressed', 'true');
  await page.goto('/market?symbol=AAPL&layout=unknown');
  await expect(page.getByText('This layout is unavailable in your account.')).toBeVisible({ timeout: 15000 });
  await page.locator('.layout-switch').click();
  const menu = page.locator('.layout-menu');
  await expect(menu.getByRole('button', { name: 'Single chart' })).toHaveAttribute('aria-pressed', 'false');
  await menu.getByRole('button', { name: /Pattern explorer/ }).click();
  await expect(page.locator('.layout-switch')).toContainText('Pattern explorer');
  await page.goto('/market?symbol=AAPL&layout=unknown');
  await page.getByRole('status').filter({ hasText: 'unavailable in your account' })
    .getByRole('button', { name: 'Single chart' }).click();
  await expect(page).not.toHaveURL(/layout=/);
});

test('switching a layout interval updates both panes and keeps intraday panel selections distinct', async ({ page }) => {
  const layout = {
    name: 'Intraday', arrangement: 'stack', sessions: 20,
    panes: [{ symbol: '$symbol', study: 'price' }, { symbol: '$symbol', study: 'rsi', period: 5 }],
    panels: [{ id: 'custom-times', title: 'Times',
      render: "hit({x:0,y:0,w:180,h:44,label:bars.at(-2).date,start:6,end:8})" }],
  };
  await mockAPI(page, {
    'GET /market-data/daily/stocks/AAPL': { data: bars },
    'GET /users/me/market-layouts': route => route.fulfill({ json: [{ id: 'times', revision: 1, layout }] }),
    'GET /market-data/intraday/stocks/AAPL': route => {
      const params = new URL(route.request().url()).searchParams;
      const start = Date.parse(params.get('to') + 'T14:30:00Z');
      const data = params.get('interval') === '15min' ? Array.from({ length: 20 }, (_, i) => ({
        time: start + i * 900000, open: 99 + i, high: 101 + i, low: 98 + i, close: 100 + i, volume: 50,
      })) : [];
      return route.fulfill({ json: { data } });
    },
  });
  await page.setViewportSize({ width: 1800, height: 1100 });
  await page.goto('/market?symbol=AAPL&layout=times');
  const picker = page.getByRole('button', { name: /Layout interval/ });
  await expect(picker).toHaveText('1D', { timeout: 15000 });
  await picker.click();
  await page.getByRole('menuitemradio', { name: '15m', exact: true }).click();
  await expect(page.locator('.layout-pane output')).toHaveText(['$119.00', '100.00']);
  await page.frameLocator('.market-panel-frame').getByRole('button', { name: /T\d\d:00$/ }).click();
  await expect(page.locator('.layout-pane output').first()).toHaveText('$108.00');
  await expect(page.locator('.history-return').first()).toHaveText(/:00 – .*:30/);
  await page.getByRole('button', { name: 'Reset', exact: true }).click();
  await expect(picker).toHaveText('1D');
  await expect(page.locator('.history-return')).toHaveCount(0);
});

test('a pane style change keeps the selected month and only saves on request', async ({ page }) => {
  const daily = Array.from({ length: 365 }, (_, i) => ({
    time: Date.UTC(2025, 0, i + 1, 16), open: 100 + i, high: 102 + i, low: 99 + i, close: 101 + i, volume: 1000,
  }));
  const layout = {
    name: 'Volume', arrangement: 'stack', sessions: 252, panels: ['monthly-returns'],
    panes: [{ symbol: '$symbol', study: 'price', candle: 'hollow', volumeOverlays: ['profile'] }],
  };
  let entry = { id: 'vol', revision: 2, layout };
  await mockAPI(page, {
    'GET /market-data/daily/stocks/AAPL': { data: daily },
    'GET /users/me/market-layouts': route => route.fulfill({ json: [entry] }),
  });
  const saved = [];
  await page.route('**/users/me/market-layouts', route => {
    if (route.request().method() !== 'POST') return route.fallback();
    saved.push(route.request().postDataJSON());
    entry = { ...entry, revision: 3, layout: saved[0].layout };
    return route.fulfill({ json: entry });
  });
  await page.setViewportSize({ width: 1800, height: 1100 });
  await page.goto('/market?symbol=AAPL&layout=vol');
  await page.frameLocator('.market-panel-frame').getByRole('button', { name: /2025-05/ }).click({ timeout: 15000 });
  const picker = page.getByRole('button', { name: /Candle type and volume/ });
  await expect(picker).toHaveAttribute('title', /Hollow · Volume profile$/);
  await picker.click();
  await page.locator('.price-menu').getByRole('button', { name: 'OHLC bars' }).click();
  await page.locator('.price-menu').getByRole('checkbox', { name: /Volume bubbles/ }).click();
  await page.keyboard.press('Escape');
  await expect(page.locator('.history-return')).toContainText('2025-05');
  await expect(page.locator('.layout-pane output')).toHaveText('$251.00');
  expect(saved).toEqual([]);
  await page.locator('.layout-preview').getByRole('button', { name: 'Save layout' }).click();
  await expect.poll(() => saved.length).toBe(1);
  expect(saved[0].layout.panes[0]).toMatchObject({ candle: 'ohlc', volumeOverlays: ['profile', 'bubbles'] });
  await expect(page.locator('.layout-preview')).toBeHidden();
  await page.reload();
  await expect(picker).toHaveAttribute('title', /OHLC bars · Volume profile · Volume bubbles$/, { timeout: 15000 });
});

test('profile candles load finer bars only when selected and flag missing history', async ({ page }) => {
  const layout = { name: 'Daily', arrangement: 'stack', sessions: 80, panes: [{ symbol: '$symbol', study: 'price' }] };
  const requests = [];
  await mockAPI(page, {
    'GET /market-data/daily/stocks/AAPL': { data: bars },
    'GET /users/me/market-layouts': route => route.fulfill({ json: [{ id: 'daily', revision: 1, layout }] }),
    'GET /market-data/intraday/stocks/AAPL': route => {
      const params = new URL(route.request().url()).searchParams;
      requests.push(params);
      const last = bars.at(-1);
      const data = [last, { ...last, time: last.time + 300000 }].filter(bar => {
        const day = new Date(bar.time).toISOString().slice(0, 10);
        return day >= params.get('from') && day <= params.get('to');
      });
      return route.fulfill({ json: { data } });
    },
  });
  await page.setViewportSize({ width: 1800, height: 1000 });
  // Distinct test colors catch both stale fallbacks and literals in the canvas painter.
  await page.addInitScript(() => {
    document.addEventListener('readystatechange', () => {
      document.documentElement.style.setProperty('--color-chart-1', '#12ab34');
      document.documentElement.style.setProperty('--color-chart-5', '#ab1234');
    }, { once: true });
    // Record at dispatch, before a delayed route handler can cross the style change.
    const fetch = window.fetch;
    window.profileRequests = [];
    window.fetch = (url, ...args) => {
      if (String(url).includes('/intraday/stocks/AAPL')) {
        window.profileRequests.push(document.querySelector('.layout-pane .price-picker-mini')?.getAttribute('aria-label'));
      }
      return fetch(url, ...args);
    };
    window.profileFills = new Set();
    const fill = CanvasRenderingContext2D.prototype.fillRect;
    CanvasRenderingContext2D.prototype.fillRect = function (...args) {
      if (this.canvas.closest('.layout-plot')) window.profileFills.add(this.fillStyle);
      return fill.apply(this, args);
    };
  });
  await page.clock.install();
  await page.goto('/market?symbol=AAPL&layout=daily');
  await expect(page.locator('.layout-pane output')).toHaveText('$180.00', { timeout: 15000 });
  await expect(page.locator('.layout-plot')).toHaveAttribute('data-spacing', /[1-9]/);
  await page.clock.runFor(450); // Include frames after the Standard viewport debounce.
  const picker = page.getByRole('button', { name: /Candle type and volume/ });
  await expect(picker).toBeVisible({ timeout: 15000 });
  await expect(picker).toHaveAccessibleName('Candle type and volume · Standard');
  await expect(page.locator('.layout-pane [data-profile]')).toHaveCount(0);
  expect(await page.evaluate(() => window.profileRequests)).toEqual([]);
  await picker.click();
  await page.locator('.price-menu').getByRole('button', { name: 'Volume profile candles' }).click();
  await page.keyboard.press('Escape');
  await expect(page.locator('[data-profile]')).toHaveAttribute('data-profile', 'profilePartial');
  await expect.poll(() => page.evaluate(() => [...window.profileFills]))
    .toEqual(expect.arrayContaining(['#12ab34', '#ab1234']));
  expect(await page.evaluate(() => window.profileRequests)).toEqual(['Candle type and volume · Volume profile candles']);
  expect(requests[0].get('interval')).toBe('5min');
  expect(requests[0].get('from')).toBeTruthy();
  expect(requests[0].get('to')).toBe('2026-09-18');
  // Closing the picker leaves the pointer over a historical candle.
  await page.mouse.move(0, 0);
  await expect(page.locator('.layout-pane output')).toHaveText('$180.00');

  // A card style change rebuilds the pane without changing the light/dark theme.
  await page.evaluate(() => {
    window.profileFills.clear();
    const newValue = document.documentElement.dataset.cardStyle === 'soft' ? 'balanced' : 'soft';
    window.dispatchEvent(new StorageEvent('storage', { key: 'cardStyle.v2', newValue }));
  });
  await expect.poll(() => page.evaluate(() => window.profileFills.has('#ab1234'))).toBe(true);
  const plot = page.locator('.layout-plot');
  const bounds = await plot.boundingBox();
  await plot.hover({ position: { x: 150, y: 110 } });
  await page.mouse.down();
  await page.mouse.move(bounds.x + 510, bounds.y + 110, { steps: 12 });
  await page.mouse.up();
  await expect.poll(() => requests.at(-1).get('from')).not.toBe(requests[0].get('from'));
  await picker.click();
  await page.locator('.price-menu').getByRole('button', { name: 'Standard' }).click();
  await expect(page.locator('[data-profile]')).toHaveCount(0);
});

test('a pane draws in chart coordinates and isolates an invalid drawing on its neighbor', async ({ page }) => {
  const layout = {
    name: 'Paint', arrangement: 'stack', sessions: 80,
    panes: [
      { symbol: '$symbol', study: 'price', draw: `
        // Painting the last candle would also color the full-width price line.
        const i = bars.length - 6;
        if (typeof document !== 'undefined') throw Error('Unexpected document');
        paint(i, '#FF00FF');
        zone(i-5, bars[i-5].low, i-2, bars[i].high, '#0000FF');
        line(i-5, bars[i-5].close, i, bars[i].close, '#00FFFF', 3);
        mark(i, bars[i].close, '#FFFF00', 'Signal');
      ` },
      { symbol: '$symbol', study: 'price', draw: "paint(-1, '#FF0000')" },
    ],
  };
  await mockAPI(page, {
    'GET /market-data/daily/stocks/AAPL': { data: bars },
    'GET /users/me/market-layouts': route => route.fulfill({ json: [{ id: 'paint', revision: 1, layout }] }),
  });
  await page.setViewportSize({ width: 1750, height: 1080 });
  // Zone fill is translucent and blends with the candles and the theme.
  await page.addInitScript(() => {
    const fill = CanvasRenderingContext2D.prototype.fillRect;
    CanvasRenderingContext2D.prototype.fillRect = function (...args) {
      if (this.canvas.closest('.layout-plot') && this.fillStyle === '#0000ff' && this.globalAlpha < 1 &&
        args[2] && args[3]) window.zoneDrawn = true;
      return fill.apply(this, args);
    };
  });
  await page.goto('/market?symbol=AAPL&layout=paint');
  await expect(page.locator('[data-drawing=ready]')).toHaveCount(1, { timeout: 15000 });
  await expect(page.locator('[data-drawing=error]')).toContainText('Invalid drawing command 1');
  const plot = page.locator('.layout-plot').first();
  const drawing = () => plot.evaluate(el => {
    let paint = false, line = false, mark = -1;
    for (const canvas of el.querySelectorAll('canvas')) {
      const pixels = canvas.getContext('2d').getImageData(0, 0, canvas.width, canvas.height).data;
      for (let i = 0; i < pixels.length; i += 4) {
        if (pixels[i + 3] < 200) continue;
        const r = pixels[i], g = pixels[i + 1], b = pixels[i + 2];
        if (r > 245 && g < 15 && b > 245) paint = true;
        if (r < 15 && g > 245 && b > 245) line = true;
        if (r > 245 && g > 245 && b < 15) mark = Math.max(mark, (i / 4) % canvas.width);
      }
    }
    return { paint, line, mark, zone: window.zoneDrawn };
  });
  await expect.poll(drawing).toMatchObject({ paint: true, line: true, zone: true });
  await expect.poll(async () => (await drawing()).mark).toBeGreaterThan(0);
  const before = (await drawing()).mark;
  const box = await plot.boundingBox();
  await plot.hover({ position: { x: 300, y: 60 } });
  await page.mouse.down();
  await page.mouse.move(box.x + 220, box.y + 60, { steps: 12 });
  await page.mouse.up();
  await expect.poll(async () => {
    const after = (await drawing()).mark;
    return after > 0 && before - after > 50 && before - after < 90;
  }).toBe(true);
});

test('a drawing that never finishes says so in the reader\'s language', async ({ page, context, baseURL }) => {
  await context.addCookies([{ name: 'locale', value: 'zh-CN', url: baseURL }]);
  const layout = { name: 'Runaway', arrangement: 'stack', sessions: 80, panes: [{ symbol: '$symbol', study: 'price', draw: 'while (true) {}' }] };
  await mockAPI(page, {
    'GET /market-data/daily/stocks/AAPL': { data: bars },
    'GET /users/me/market-layouts': route => route.fulfill({ json: [{ id: 'runaway', revision: 1, layout }] }),
  });
  await page.setViewportSize({ width: 1750, height: 1080 });
  await page.goto('/market?symbol=AAPL&layout=runaway');
  await expect(page.locator('[data-drawing=error] [role=alert]')).toHaveText('绘图超时', { timeout: 15000 });
});

test('live layout follows both sides of a spread, reruns drawings and preserves panel filters', async ({ page }) => {
  const now = Date.UTC(2026, 8, 18, 15);
  await page.clock.install({ time: new Date(now) });
  const layout = {
    name: 'Live spread', arrangement: 'grid', sessions: 63,
    panes: [
      { symbol: '$symbol', study: 'price', draw: "if (bars.at(-1).close > 185) paint(bars.length - 2, '#FF00FF');" },
      { symbol: '$symbol', study: 'strength', benchmark: 'SPY', period: 10 },
    ],
    panels: [{
      id: 'custom-live', title: 'Last trade',
      render: "if (bars.at(-1).close > 185) hit({x:160,y:0,w:80,h:40,label:'New',start:1,end:5}); hit({x:0,y:0,w:140,h:40,label:(state ? 'Filtered ' : 'Price ') + bars.at(-1).close,value:true});",
    }],
  };
  const messages = [];
  let socket;
  await page.route('**/ws/v1/market-data/status', r => r.fulfill({ json: { enabled: true } }));
  await page.routeWebSocket(/\/market-data\/aggregates\//, ws => {
    socket = ws;
    ws.onMessage(message => messages.push(JSON.parse(message)));
  });
  const daily = { data: bars, cache: { market_phase: 'open' } };
  await mockAPI(page, {
    'GET /market-data/daily/stocks/AAPL': daily,
    'GET /market-data/daily/stocks/SPY': daily,
    'GET /users/me/market-layouts': r => r.fulfill({ json: [{ id: 'live', revision: 1, layout }] }),
  });
  await page.setViewportSize({ width: 1800, height: 1100 });
  await page.goto('/market?symbol=AAPL&layout=live');
  const panel = page.frameLocator('.market-panel-frame');
  await panel.getByRole('button', { name: 'Price 180' }).press('Enter', { timeout: 15000 });
  await expect(panel.getByRole('button', { name: 'Filtered 180' })).toBeFocused();
  await expect.poll(() => messages.filter(m => m.action === 'subscribe').flatMap(m => m.symbols).sort())
    .toEqual(['AAPL', 'SPY']);
  const send = (symbol, close) => socket.send(JSON.stringify({
    type: 'aggregate', data: { symbol, time: now + 30000, open: close, high: close, low: close, close, volume: 3 },
  }));
  const values = page.locator('.layout-pane output');
  const painted = () => hasMagenta(page.locator('.layout-plot').first());
  expect(await painted()).toBe(false);
  send('AAPL', 190);
  await expect(values.first()).toHaveText('$190.00');
  await expect(values.last()).toHaveText('5.88 pp');
  await expect.poll(painted).toBe(true);
  await expect(panel.getByRole('button', { name: 'Filtered 190' })).toBeFocused();
  send('SPY', 190);
  await expect(values.last()).toHaveText('0.00 pp');
  await expect(values.first()).toHaveText('$190.00');
  await page.getByRole('button', { name: 'Chart layouts' }).click();
  await page.getByRole('button', { name: 'Single chart' }).click();
  await expect.poll(() => messages.filter(m => m.action === 'unsubscribe').flatMap(m => m.symbols)).toEqual(['SPY']);
});

test('mixed intervals keep their own bars, sources and chat windows through save and reload', async ({ page }) => {
  const layout = {
    name: 'Two clocks', arrangement: 'grid', sessions: 20,
    panes: [{ symbol: '$symbol', study: 'price' }, { symbol: '$symbol', study: 'index', benchmark: 'SPY' }],
  };
  const start = Date.UTC(2026, 11, 1, 14, 30);
  const data = Array.from({ length: 20 }, (_, i) => ({
    time: start + i * 300000, open: 99 + i, high: 101 + i, low: 98 + i, close: 100 + i, volume: 50,
  }));
  const source = (name, label, lag) => ({ data, freshness: {
    source: name, interval: '5min', label, measured: true, lag_s: lag, actual_latest: data.at(-1).time,
  } });
  let entry = { id: 'mixed', revision: 1, layout };
  await page.clock.setFixedTime(new Date('2026-12-01T16:06:00Z'));
  await mockAPI(page, {
    'GET /workspaces': { workspaces: [WORKSPACE], total: 1, limit: 50, offset: 0 },
    'GET /users/me/market-layouts': route => route.fulfill({ json: [entry] }),
    'GET /market-data/daily/stocks/AAPL': { data: bars },
    'GET /market-data/daily/stocks/SPY': { data: bars },
    'GET /market-data/intraday/stocks/AAPL': source('fmp', 'live', 0),
    'GET /market-data/intraday/stocks/SPY': source('yfinance', 'delayed', 900),
  });
  await page.route('**/users/me/market-layouts', route => {
    if (route.request().method() !== 'POST') return route.fallback();
    entry = { ...entry, revision: 2, layout: route.request().postDataJSON().layout };
    return route.fulfill({ json: entry });
  });
  await page.setViewportSize({ width: 1800, height: 1100 });
  await page.goto('/market?symbol=AAPL&layout=mixed&ws=ws-mine');
  const intervals = page.locator('.pane-interval');
  await expect(intervals).toHaveText(['1D', '1D'], { timeout: 15000 });
  await intervals.last().click();
  await page.getByRole('menuitemradio', { name: '5m', exact: true }).click();
  await expect(intervals).toHaveText(['1D', '5m']);
  await expect(intervals.last()).toHaveAttribute('title', /AAPL · FMP · live.*\nSPY · Yahoo Finance · .*15/);
  await expect(intervals.first()).not.toHaveAttribute('title', /FMP|Yahoo/);
  const badge = page.locator('.legend-lead-status');
  await expect(badge).toHaveText('Chart delayed');
  await badge.hover();
  const detail = page.locator('.legend-lead-source');
  await expect(detail).toContainText('AAPL 5m: FMP · live');
  await expect(detail).toContainText('SPY 5m: Yahoo Finance · delayed 15 min');
  await page.keyboard.press('Escape');
  await page.locator('.layout-preview').getByRole('button', { name: 'Save layout' }).click();
  await expect(page.locator('.layout-preview')).toBeHidden();
  expect(entry.layout.panes.map(p => p.timeframe)).toEqual([undefined, '5min']);
  await page.reload();
  await expect(intervals).toHaveText(['1D', '5m'], { timeout: 15000 });
  await expect(page.locator('.layout-pane output').last()).toHaveText('19.00% / 19.00%');
  // Initial sizing must tolerate one interval finishing before the other.
  await expect.poll(() => page.locator('.layout-plot').first().evaluate(el => Number(el.dataset.spacing)))
    .toBeLessThan(40);
  const payload = await sendLayoutQuestion(page);
  const view = payload.chart_views[0].layout;
  expect(view.timeframes).toEqual(['1day', '5min']);
  expect(view.windows[1][1]).toBe('2026-12-01T16:05:00');
  expect(view.windows[0][1]).not.toEqual(view.windows[1][1]);
  const instruction = payload.additional_context.find(c => c.type === 'skills').instruction;
  const context = JSON.parse(instruction.split('Visible data: ')[1]);
  expect(context.panes[1]).toMatchObject({ timeframe: '5min', asOf: '2026-12-01T11:05',
    sources: [{ provider: 'fmp', label: 'live' }, { provider: 'yfinance', label: 'delayed' }] });
});
