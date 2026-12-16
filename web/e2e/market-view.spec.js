import { PANEL_CAPTURE_MS } from '../src/packs/finance/marketLayouts/panelTiming';
import { test, expect, mockAPI } from './fixtures.js';

const WORKSPACE = { workspace_id: 'ws-mine', name: 'Mine', status: 'ready', is_home: false, config: {}, created_at: '2025-01-01T00:00:00Z', updated_at: '2025-01-01T00:00:00Z' };

/** A MarketView pref as stored, under whatever user scope the build keys it by. */
const storedPref = (page, name) => page.evaluate((suffix) => {
  const key = Object.keys(localStorage).find((k) => k.endsWith(suffix));
  return key ? localStorage.getItem(key) : null;
}, `market-chart:${name}`);

const switchTheme = page => page.evaluate(() => {
  const newValue = document.documentElement.dataset.theme === 'light' ? 'dark' : 'light';
  window.dispatchEvent(new StorageEvent('storage', { key: 'theme', newValue }));
  return newValue;
});

test.describe('MarketView workspace restore', () => {
  for (const mode of ['fast', 'ptc']) {
    test(`a stored workspace missing from the list is never requested (${mode})`, async ({ page }) => {
      await page.addInitScript((m) => {
        if (sessionStorage.getItem('seeded')) return;
        sessionStorage.setItem('seeded', '1');
        localStorage.setItem('market-chart:mode', JSON.stringify(m));
        localStorage.setItem('market-chart:selectedWorkspaceId', JSON.stringify('ws-gone'));
      }, mode);
      const named = [];
      page.on('request', (req) => {
        const url = new URL(req.url());
        if (url.pathname.startsWith('/api/') && `${url.pathname}${url.search}`.includes('ws-gone')) named.push(url.pathname + url.search);
      });
      await mockAPI(page, {
        'GET /workspaces': (route) => route.fulfill({
          status: 200,
          contentType: 'application/json',
          body: JSON.stringify({ workspaces: [WORKSPACE], total: 1, limit: 50, offset: 0 }),
        }),
      });

      await page.goto('/market?symbol=AAPL');
      // The reconcile lands on the Chief of Staff and the first listed workspace,
      // after a first paint that can outlast the 5s default on a loaded machine.
      await expect.poll(() => storedPref(page, 'selectedWorkspaceId'), { timeout: 15000 }).toBe('"ws-mine"');
      await expect.poll(() => storedPref(page, 'mode')).toBe('"fast"');
      expect(named).toEqual([]);
    });
  }
});

test('chart menus switch by keyboard and close on selection, outside press and resize', async ({ page }) => {
  await mockAPI(page, {});
  const wide = { width: 2200, height: 1000 };
  const narrow = { width: 950, height: 900 };
  await page.setViewportSize(wide);
  await page.goto('/market?symbol=AAPL');
  const intervals = page.locator('.toolbar-dropdown > .interval-btn');
  const indicators = page.locator('.toolbar-item--indicators > button');
  const tools = page.locator('.toolbar-item--tools > button');
  const overflow = page.locator('.toolbar-item--menu > button');
  const panels = page.locator('.toolbar-dropdown-panel');

  await intervals.click();
  await expect(page.locator('.interval-dropdown-panel')).toBeVisible();
  // Keyboard activation skips the outside pointerdown that would close the first menu.
  await indicators.press('Enter');
  await expect(page.locator('.toolbar-item--indicators .toolbar-dropdown-panel')).toBeVisible();
  await expect(panels).toHaveCount(1);
  await tools.click();
  await expect(page.locator('.toolbar-item--tools .toolbar-dropdown-panel')).toBeVisible();
  await tools.click();
  await expect(panels).toHaveCount(0);

  await indicators.click();
  await page.locator('.chart-tools').click({ position: { x: 2, y: 2 } });
  await expect(panels).toHaveCount(0);
  await intervals.click();
  await page.locator('.interval-dropdown-item:not(.interval-btn-disabled)').first().click();
  await expect(panels).toHaveCount(0);

  await page.setViewportSize(narrow);
  await overflow.click();
  await expect(page.locator('.compact-menu-panel')).toBeVisible();
  await page.setViewportSize(wide);
  await expect(overflow).toHaveCount(0);
  await page.setViewportSize(narrow);
  await expect(overflow).toBeVisible();
  await expect(panels).toHaveCount(0);
});

const bars = Array.from({ length: 80 }, (_, i) => ({
  time: Date.UTC(2026, 6, i + 1, 16), open: 100 + i, high: 102 + i, low: 99 + i, close: 101 + i, volume: 1000,
}));

test('MA and RSI can be hidden independently and restored with their periods', async ({ page }) => {
  await mockAPI(page, { 'GET /market-data/daily/stocks/AAPL': { data: bars } });
  await page.setViewportSize({ width: 2200, height: 1000 });
  await page.goto('/market?symbol=AAPL');

  const values = page.locator('.chart-indicators');
  const pricePane = page.locator('.chart-wrapper .tv-lightweight-charts tr').first();
  const height = () => pricePane.evaluate((row) => row.clientHeight);
  const button = (name) => page.getByRole('button', { name, exact: true });
  await expect(values).toContainText('RSI (14): 100', { timeout: 15000 });
  const originalHeight = await height();
  // The data can arrive while the chart's reveal animation still hides the buttons.
  const ma20 = values.getByTitle('Hide MA20');
  await expect(ma20).toBeVisible();
  await ma20.press('Enter');
  await expect(values.getByTitle('Hide MA50')).toBeFocused();
  await page.locator('.toolbar-item--indicators > button').click();
  await button('RSI (7)').click();
  await button('Moving averages').click();
  await expect(values).toHaveText('RSI (7): 100');
  await button('RSI').click();
  await expect(values).toHaveCount(0);
  await expect.poll(height).toBeGreaterThan(originalHeight);
  await expect.poll(() => storedPref(page, 'showRsi')).toBe('false');
  await page.reload();
  await page.setViewportSize({ width: 950, height: 900 });
  await page.locator('.toolbar-item--menu > button').click();
  await expect(button('Moving averages')).toHaveAttribute('aria-pressed', 'false');
  await expect(button('RSI')).toHaveAttribute('aria-pressed', 'false');
  await button('Moving averages').click();
  await expect(values).toHaveText('MA50: 155.50');
  await button('RSI').click();
  await expect(values).toContainText('RSI (7): 100');
  await expect(button('RSI (7)')).toHaveAttribute('aria-pressed', 'true');
  await expect(button('MA20')).toHaveAttribute('aria-pressed', 'false');
  await page.locator('.toolbar-item--menu > button').click();
  await values.getByTitle('Hide RSI (7)').press('Enter');
  await expect(values).toHaveText('MA50: 155.50');
  await expect(values.getByTitle('Hide MA50')).toBeFocused();
  await values.getByTitle('Hide MA50').press('Enter');
  await expect(page.locator('.toolbar-item--menu > button')).toBeFocused();
});

test('restoring a long MA during a scroll retries after the empty page', async ({ page }) => {
  let release;
  const scroll = new Promise(resolve => { release = resolve; });
  const older = [];
  for (let time = bars[0].time - 86400000; older.length < 120; time -= 86400000) {
    if (![0, 6].includes(new Date(time).getUTCDay())) older.unshift({ ...bars[0], time });
  }
  let requests = 0;
  await mockAPI(page, {
    'GET /market-data/daily/stocks/AAPL': async route => {
      const n = ++requests;
      if (n === 1) return route.fulfill({ json: { data: bars } });
      const { from, to } = Object.fromEntries(new URL(route.request().url()).searchParams);
      const date = bar => new Date(bar.time).toISOString().slice(0, 10);
      expect(to < date(bars[0])).toBe(true);
      if (n === 2) await scroll;
      const coversHistory = from <= date(older[0]) && to >= date(older.at(-1));
      return route.fulfill({ json: { data: n === 3 && coversHistory ? older : [] } });
    },
  });
  await page.setViewportSize({ width: 2100, height: 1000 });
  await page.goto('/market?symbol=AAPL&tf=1day');
  const values = page.locator('.chart-indicators');
  await expect(values).toContainText('MA50: 155.50', { timeout: 15000 });
  await page.locator('.range-btn').filter({ hasText: 'All' }).click();
  await expect.poll(() => requests).toBe(2);
  await page.locator('.toolbar-item--indicators > button').click();
  await page.getByRole('button', { name: 'MA200', exact: true }).click();
  await expect(values).toContainText('MA200: —');
  expect(requests).toBe(2);
  release();
  await expect(values).toContainText('MA200: 116.80');
});

const hasMagenta = locator => locator.evaluate(el =>
  [...el.querySelectorAll('canvas')].some(canvas => {
    const pixels = canvas.getContext('2d').getImageData(0, 0, canvas.width, canvas.height).data;
    for (let i = 0; i < pixels.length; i += 4) {
      if (pixels[i] > 245 && pixels[i+1] < 15 && pixels[i+2] > 245 && pixels[i+3] > 200) return true;
    }
    return false;
  }));

test('restoring RSI beside an agent pane keeps the panes separate', async ({ page }) => {
  const layer = {
    id: 'osc', version: 1, title: 'Oscillator', symbol: 'AAPL', timeframe: '1day', source: { kind: 'python' },
    panes: [{ id: 'osc', title: 'Oscillator', height: 0.2 }],
    series: [{
      id: 'signal', title: 'Signal', pane: 'osc', type: 'line', color: '#FF00FF',
      data: bars.map(({ time }, i) => ({ time: new Date(time).toISOString().slice(0, 10), value: i })),
    }],
    levels: [], fills: [], markers: [], regimes: [], drawings: [], alerts: [],
  };
  const row = { workspace_id: 'ws-mine', chart_id: 'AAPL:1day', symbol: 'AAPL', timeframe: '1day', layer_id: layer.id, layer };
  await mockAPI(page, {
    'GET /workspaces': { workspaces: [WORKSPACE], total: 1, limit: 50, offset: 0 },
    'GET /workspaces/ws-mine/chart-annotations': { charts: [{ layers: [row] }] },
    'GET /market-data/daily/stocks/AAPL': { data: bars },
  });
  await page.setViewportSize({ width: 2200, height: 1000 });
  await page.goto('/market?symbol=AAPL&ws=ws-mine');
  const oscillator = () => hasMagenta(page.locator('.chart-wrapper .tv-lightweight-charts tr:has(canvas)').nth(-2));
  const indicators = page.locator('.chart-indicators');
  const separators = page.locator('.chart-wrapper .tv-lightweight-charts td[colspan="3"]');
  await expect(separators).toHaveCount(2, { timeout: 15000 });
  await expect(indicators).toContainText('RSI (14)');
  await expect.poll(oscillator).toBe(true);
  await page.locator('.toolbar-item--indicators > button').click();
  const rsi = page.getByRole('button', { name: 'RSI', exact: true });
  await rsi.click();
  await expect(separators).toHaveCount(1);
  await expect(indicators).not.toContainText('RSI (14)');
  await expect.poll(oscillator).toBe(true);
  await rsi.click();
  await expect(separators).toHaveCount(2);
  await expect(indicators).toContainText('RSI (14)');
  await expect.poll(oscillator).toBe(true);
});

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
  await expect(first).toBeVisible();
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
    await sync.click({ timeout: 3000 });
    await expect(sync).toHaveAttribute('aria-pressed', 'false');
  } finally {
    release();
  }
  await expect(page.getByRole('img', { name: /Loading bars/ })).toBeHidden();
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
  await expect(page.locator('.layout-switch')).toContainText('Momentum');
  await expect(page.getByRole('button', { name: '3M', exact: true })).toHaveAttribute('aria-pressed', 'true');
  await page.goto('/market?symbol=AAPL&layout=unknown');
  await expect(page.getByText('This layout is unavailable in your account.')).toBeVisible();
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

test.describe('chart actions on touch screens', () => {
  test.use({ hasTouch: true, viewport: { width: 320, height: 915 } });

  const checkTargets = async (page, selector, count) => {
    const buttons = page.locator(selector).getByRole('button');
    await expect.poll(() => buttons.evaluateAll(items => items.map(button => {
      const { x, y, width, height } = button.getBoundingClientRect();
      return [[0, -21], [0, 21], [-21, 0], [21, 0]].every(([dx, dy]) =>
        button.contains(document.elementFromPoint(x + width / 2 + dx, y + height / 2 + dy)));
    }))).toEqual(Array(count).fill(true));
  };

  test('layout recovery actions have separate touch targets after a failed or empty read', async ({ page }) => {
    let failed = true;
    await mockAPI(page, {
      'GET /market-data/daily/stocks/AAPL': { data: bars },
      'GET /users/me/market-layouts': route => route.fulfill(failed
        ? { status: 500, json: { detail: 'Unavailable' } } : { json: [] }),
    });
    await page.goto('/market?symbol=AAPL&layout=unknown');
    const recovery = '.multi-chart > [role=status]';
    const tapEdge = async (name, offset) => {
      const box = await page.locator(recovery).getByRole('button', { name }).boundingBox();
      await page.touchscreen.tap(box.x + box.width / 2, box.y + box.height / 2 + offset);
    };
    await expect(page.locator(recovery)).toContainText('Couldn’t load your chart layouts', { timeout: 15000 });
    await checkTargets(page, recovery, 2);
    failed = false;
    await tapEdge('Retry loading my layouts', 21);
    await expect(page.locator(recovery)).toContainText('unavailable in your account');
    await checkTargets(page, recovery, 2);
    await tapEdge('Single chart', -21);
    await expect(page).not.toHaveURL(/layout=/);
  });

  test('custom panel controls borrow empty space without taking a neighbor’s taps', async ({ page }) => {
    const layout = {
      name: 'Filters', arrangement: 'stack', sessions: 63, panes: [{ symbol: '$symbol', study: 'price' }],
      panels: [{ id: 'custom-events', title: 'Events', render: `
        hit({x:width, y:0, w:30, h:40, label:'Outside', value:'Hidden'});
        hit({x:-10, y:0, w:90, h:40, label:state || 'Filter', value:'Applied'});
        for (const [x,y,label] of [[110,12,'A'],[134,12,'B'],[110,36,'C'],[210,25,'D']]) {
          hit({x,y,w:20,h:20,label,value:label});
        }
      ` }],
    };
    await mockAPI(page, {
      'GET /users/me/market-layouts': [{ id: 'events', revision: 1, layout }],
      'GET /market-data/daily/stocks/AAPL': { data: bars },
    });
    await page.goto('/market?symbol=AAPL&layout=events');
    const panel = page.frameLocator('[data-panel=custom-events]');
    const filter = panel.getByRole('button', { name: 'Filter' });
    await filter.scrollIntoViewIfNeeded();
    await expect(panel.locator('button[aria-label="Outside"]')).toHaveCount(0);
    await expect(filter).toHaveAttribute('data-choice', '2');
    // Probe both sides of the four-pixel gaps and all four edges of isolated D.
    expect(await filter.evaluate(button => {
      const { x, y } = button.getBoundingClientRect();
      return [[130,24],[133,24],[120,33],[120,35],[199,35],[241,35],[220,14],[220,56]]
        .map(([dx, dy]) => document.elementFromPoint(x + dx, y + dy)?.title);
    })).toEqual(['A', 'B', 'A', 'C', 'D', 'D', 'D', 'D']);
    const box = await filter.boundingBox();
    expect(box.width).toBe(80);
    expect(box.height).toBe(40);
    await page.touchscreen.tap(box.x + 30, box.y + 42);
    await expect(panel.getByRole('button', { name: 'Applied' })).toBeVisible();
  });

  test('all five candle styles have separate touch targets', async ({ page }) => {
    await mockAPI(page, { 'GET /market-data/daily/stocks/AAPL': { data: bars } });
    await page.goto('/market?symbol=AAPL&layout=pattern-explorer');
    await page.locator('.price-picker-mini').first().tap({ timeout: 15000 });
    await checkTargets(page, '.price-types', 5);
  });

  test('wrapped indicator shortcuts keep separate touch targets', async ({ page }) => {
    await mockAPI(page, { 'GET /market-data/daily/stocks/AAPL': { data: bars } });
    await page.setViewportSize({ width: 1400, height: 920 });
    await page.goto('/market?symbol=AAPL');
    const values = page.locator('.chart-subrow-readouts');
    await expect(values).toContainText('RSI (14): 100', { timeout: 15000 });
    await values.evaluate(group => { group.style.maxWidth = '150px'; });
    await checkTargets(page, '.chart-subrow-readouts', 3);
  });

  test('similar-period lookbacks and matches have separate touch targets inside the panel', async ({ page }) => {
    const daily = Array.from({ length: 550 }, (_, i) => ({
      ...bars[i % bars.length], time: Date.UTC(2026, 0, i + 1, 16),
    }));
    await mockAPI(page, { 'GET /market-data/daily/stocks/AAPL': { data: daily } });
    await page.goto('/market?symbol=AAPL&layout=pattern-explorer');
    const panel = page.frameLocator('[data-panel=similar-periods]');
    const longest = panel.getByRole('button', { name: '40', exact: true });
    await expect(longest).toBeEnabled({ timeout: 15000 });
    await checkTargets(panel, 'nav', 3);
    const frame = page.locator('[data-panel=similar-periods]');
    await frame.scrollIntoViewIfNeeded();
    // Wait for the outer chart to settle before tapping above the visible button.
    await expect.poll(() => frame.evaluate(el => {
      const { x, y, width } = el.getBoundingClientRect();
      return document.elementFromPoint(x + width - 31, y + 1) === el;
    })).toBe(true);
    const box = await longest.boundingBox();
    expect(box.height).toBeLessThan(28);
    await page.touchscreen.tap(box.x + box.width / 2, box.y + box.height / 2 - 21);
    await expect(longest).toHaveAttribute('aria-pressed', 'true');

    // At 390px the dates fit on one line, making the cards shorter than 44px.
    await page.setViewportSize({ width: 390, height: 915 });
    await expect.poll(() => frame.evaluate(el => el.clientWidth)).toBe(390);
    await checkTargets(panel, '#cases', 5);
    const match = panel.locator('#cases button').nth(1);
    expect(await match.evaluate(button => {
      const { right, y, height } = button.getBoundingClientRect();
      return [right + 1, right + 3].map(x => document.elementFromPoint(x, y + height / 2)?.closest('button')?.dataset.choice);
    })).toEqual(['2', '3']);
    await match.scrollIntoViewIfNeeded();
    const card = await match.boundingBox();
    await page.touchscreen.tap(card.x + card.width / 2, card.y + card.height / 2 + 21);
    await expect(match).toHaveAttribute('aria-pressed', 'true');
    await expect(page.locator('.history-return')).toBeVisible();
  });

  test('month tiles share the gutters and select UTC trading dates', async ({ page }) => {
    // Dec 31 through Feb 1. The February jump must stay out of January.
    const daily = Array.from({ length: 33 }, (_, i) => {
      const price = i === 32 ? 220 : i === 31 ? 110 : 100;
      return { time: Date.UTC(2026, 0, i), open: price, high: price, low: price, close: price, volume: 100 };
    });
    await mockAPI(page, { 'GET /market-data/daily/stocks/BTC-USD': { data: daily, timezone: 'UTC' } });
    await page.goto('/market?symbol=BTC-USD&layout=pattern-explorer');
    const panel = page.frameLocator('[data-panel=monthly-returns]');
    const january = panel.getByRole('button', { name: '2026-01 +10.0%' });
    await expect(january).toBeVisible({ timeout: 15000 });
    await expect(panel.locator('#asof')).toContainText('2026-02-01');
    expect(await january.evaluate(button => {
      const { right, y, height } = button.getBoundingClientRect();
      return [right, right + 1].map(x => document.elementFromPoint(x, y + height / 2)?.dataset.choice);
    })).toEqual(['2026-01', '2026-02']);
    await january.tap();
    await expect(page.locator('.layout-pane .history-return')).toContainText('2026-01-01 – 2026-01-31');
    await expect(page.locator('.layout-date')).toContainText('2026-01-31');
    await expect(page.locator('.layout-pane output')).toHaveText(/^\$110\.0+$/);
  });

  test('the edge of Latest returns from a historical month without touching the chart', async ({ page }) => {
    await mockAPI(page, { 'GET /market-data/daily/stocks/AAPL': { data: bars } });
    await page.goto('/market?symbol=AAPL&layout=pattern-explorer');
    const month = page.frameLocator('[data-panel=monthly-returns]').getByRole('button', { name: /2026-08/ });
    await month.tap({ timeout: 15000 });
    const latest = page.locator('.layout-pane .history-return');
    await expect(latest).toContainText('2026-08');
    await latest.scrollIntoViewIfNeeded();
    const box = await latest.boundingBox();
    expect(box.height).toBeGreaterThanOrEqual(44);
    await page.touchscreen.tap(box.x + box.width / 2, box.y + box.height / 2 - 21);
    await expect(latest).toHaveCount(0);
    await expect(month).toHaveAttribute('aria-pressed', 'false');
  });

  test('preview and editor buttons own the edges of their 44px touch targets', async ({ page }) => {
    const layout = { name: 'Daily', arrangement: 'stack', sessions: 80, panes: [{ symbol: '$symbol', study: 'price' }] };
    await mockAPI(page, {
      'GET /market-data/daily/stocks/AAPL': { data: bars },
      'GET /users/me/market-layouts': [{ id: 'draft', revision: 0, updated_at: '2026-01-02T10:00:00Z', layout }],
    });
    await page.goto('/market?symbol=AAPL&layout=draft');
    await expect(page.locator('.layout-preview')).toBeVisible({ timeout: 15000 });
    await checkTargets(page, '.layout-preview', 2);
    await page.locator('.layout-switch').tap();
    await page.getByRole('button', { name: /Edit and save/ }).tap();
    await checkTargets(page, '.layout-editor', 4);
  });
});

// Observe the final layout export, excluding individual chart canvases.
function watchLayoutPng(mode) {
  const root = document.querySelector('.layout-viewport');
  const encode = HTMLCanvasElement.prototype.toDataURL;
  let attempt = 0;
  HTMLCanvasElement.prototype.toDataURL = function (...args) {
    const png = encode.apply(this, args);
    if (args[0] === 'image/png' && Math.abs(this.width - root.clientWidth) <= 1 && Math.abs(this.height - root.clientHeight) <= 1) {
      if (mode === 'invalidate') {
        root.dataset.navigation = 'changed-' + ++attempt;
        window.invalidations = attempt;
      } else {
        HTMLCanvasElement.prototype.toDataURL = encode;
        window.replacementPng = png;
      }
    }
    return png;
  };
}

test('a delayed quick-query screenshot leaves a newer layout prompt in place', async ({ page }) => {
  await mockAPI(page, {
    'GET /workspaces': { workspaces: [WORKSPACE], total: 1, limit: 50, offset: 0 },
    'GET /market-data/daily/stocks/AAPL': { data: bars },
  });
  await page.setViewportSize({ width: 1800, height: 1090 });
  await page.goto('/market?symbol=AAPL&layout=pattern-explorer&ws=ws-mine');
  await page.frameLocator('[data-panel="monthly-returns"]').getByRole('button').first().waitFor();
  await page.locator('.layout-switch').click();
  await page.locator('.layout-ask').click();
  const composer = page.getByRole('textbox', { name: 'Message to the agent' });
  const quick = page.locator('.market-quick-query-card').first();
  const query = await quick.innerText();
  const holdCapture = () => page.evaluate(timeout => {
    window.releasePanel = null;
    // Keep the fallback from committing a partial PNG before we release the reply.
    const schedule = window.setTimeout;
    window.setTimeout = (fn, ms, ...args) => schedule(fn, ms === timeout ? 60000 : ms, ...args);
    const panel = document.querySelector('[data-panel="monthly-returns"]');
    window.addEventListener('message', function hold(event) {
      if (event.source !== panel.contentWindow || !event.data?.png) return;
      window.removeEventListener('message', hold, true);
      event.stopImmediatePropagation();
      window.releasePanel = () => window.dispatchEvent(new MessageEvent('message', event));
    }, true);
  }, PANEL_CAPTURE_MS);
  await holdCapture();
  await quick.click();
  await page.waitForFunction(() => !!window.releasePanel);
  const send = page.getByRole('button', { name: 'Send message', exact: true });
  await expect(send).toBeDisabled();
  await expect(page.getByText('Attaching chart…')).toBeVisible();
  await composer.press('Enter');
  await expect(composer).toHaveValue(query);
  await page.locator('.layout-switch').click();
  await page.getByRole('button', { name: 'Explore ideas with agent' }).click();
  await expect(composer).toHaveValue(/What could you build/);
  await expect(page.locator('img[alt="Chart"]')).toHaveCount(0);
  await expect(send).toBeDisabled();
  await page.evaluate(() => window.releasePanel());
  await expect(page.locator('img[alt="Chart"]')).toBeVisible();
  await expect(send).toBeEnabled();
  await expect(composer).toHaveValue(/What could you build/);

  const image = page.locator('img[alt="Chart"]');
  const original = await image.getAttribute('src');
  const month = page.frameLocator('[data-panel="monthly-returns"]').getByRole('button').first();
  await month.click();
  await expect(month).toHaveAttribute('aria-pressed', 'true');
  await holdCapture();
  await page.getByRole('button', { name: 'Capture chart' }).click();
  await page.waitForFunction(() => !!window.releasePanel);
  await page.getByRole('status').filter({ hasText: 'Attaching chart' }).getByRole('button', { name: 'Cancel' }).click();
  await expect(send).toBeEnabled();
  // Cancellation unlocks Send before the pending PNG has finished composing.
  // Wait for that distinct image and give the attachment a chance to commit.
  await page.evaluate(watchLayoutPng, 'record-next');
  await page.evaluate(() => window.releasePanel());
  await page.waitForFunction(() => !!window.replacementPng);
  await page.evaluate(() => new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve))));
  expect(await page.evaluate(() => window.replacementPng === document.querySelector('img[alt="Chart"]').src)).toBe(false);
  expect(await image.getAttribute('src')).toBe(original);
});

test('a failed quick query cannot send an earlier chart, while manual recapture keeps it', async ({ page }) => {
  await mockAPI(page, {
    'GET /workspaces': { workspaces: [WORKSPACE], total: 1, limit: 50, offset: 0 },
    'GET /market-data/daily/stocks/AAPL': { data: bars },
  });
  await page.setViewportSize({ width: 1800, height: 1090 });
  await page.goto('/market?symbol=AAPL&layout=pattern-explorer&ws=ws-mine');
  const month = page.frameLocator('[data-panel="monthly-returns"]').getByRole('button').first();
  await month.waitFor();
  await page.locator('.layout-switch').click();
  await page.locator('.layout-ask').click();
  const capture = page.getByRole('button', { name: 'Capture chart' });
  const image = page.locator('img[alt="Chart"]');
  await capture.click();
  await expect(image).toBeVisible();
  const original = await image.getAttribute('src');
  await month.click();
  await expect(month).toHaveAttribute('aria-pressed', 'true');

  // Invalidate each finished capture, even if the monthly panel missed
  // its deadline and the chart was exported without that panel's PNG.
  await page.evaluate(watchLayoutPng, 'invalidate');
  await capture.click();
  await expect(page.getByText("Couldn't add the image").first()).toBeVisible({ timeout: 10000 });
  expect(await page.evaluate(() => window.invalidations)).toBe(2);
  expect(await image.getAttribute('src')).toBe(original);
  const quick = page.locator('.market-quick-query-card').first();
  const question = await quick.innerText();
  await quick.click();
  await expect(image).toHaveCount(0);
  const composer = page.getByRole('textbox', { name: 'Message to the agent' });
  await expect(composer).toHaveValue(question);
  await expect.poll(() => page.evaluate(() => window.invalidations), { timeout: 10000 }).toBe(4);
  await expect(page.getByRole('button', { name: 'Send message', exact: true })).toBeEnabled({ timeout: 10000 });
  await page.route('**/threads/**/messages', route => route.fulfill({ status: 200, contentType: 'text/event-stream', body: '' }));
  const sent = page.waitForRequest(r => r.method() === 'POST' && r.url().endsWith('/messages'));
  await composer.press('Enter');
  expect((await sent).postDataJSON().additional_context.filter(c => c.type === 'image')).toEqual([]);
});

function panelPixels(page, png, ids) {
  return page.evaluate(async ({ png, ids }) => {
    const image = new Image();
    image.src = png;
    await image.decode();
    const root = document.querySelector('.layout-viewport').getBoundingClientRect();
    const canvas = document.createElement('canvas');
    canvas.width = image.width;
    canvas.height = image.height;
    const ctx = canvas.getContext('2d');
    ctx.drawImage(image, 0, 0);
    return ids.map(id => {
      const rect = document.querySelector('[data-panel="' + id + '"]').getBoundingClientRect();
      return [...ctx.getImageData(rect.x - root.x + rect.width / 2, rect.y - root.y + rect.height / 2, 1, 1).data];
    });
  }, { png, ids });
}

async function sendLayoutQuestion(page) {
  await page.locator('.layout-switch').click();
  await page.locator('.layout-ask').click();
  const composer = page.getByRole('textbox', { name: 'Message to the agent' });
  await composer.fill('Inspect my layout');
  await page.route('**/threads/**/messages', route => route.fulfill({ status: 200, contentType: 'text/event-stream', body: '' }));
  const sent = page.waitForRequest(r => r.method() === 'POST' && r.url().endsWith('/messages'));
  await composer.press('Enter');
  return (await sent).postDataJSON();
}

test('only the sending layout replies with a chart and sandboxed panels', async ({ page }) => {
  const daily = Array.from({ length: 365 }, (_, i) => ({
    time: Date.UTC(2025, 0, i + 1, 16), open: 100 + i, high: 102 + i, low: 99 + i, close: 101 + i, volume: 1000,
  }));
  daily[150] = { ...daily[150], low: 0.0000004, close: 0.0000005 };
  const other = await page.context().newPage();
  const uploads = [];
  async function openLayout(tab) {
    await mockAPI(tab, {
      'GET /workspaces': { workspaces: [WORKSPACE], total: 1, limit: 50, offset: 0 },
      'GET /market-data/daily/stocks/AAPL': { data: daily },
    });
    await tab.route('**/market-layouts/capture/*', route => {
      uploads.push({ tab, request: route.request() });
      return route.fulfill({ status: 204 });
    });
    // dispatchEvent doesn't await async listeners. Collect their promises
    // so a slow reply from the other tab can't escape the assertion.
    await tab.addInitScript(() => {
      const wrappers = new WeakMap();
      const add = window.addEventListener;
      const remove = window.removeEventListener;
      window.addEventListener = function (type, listener, options) {
        if (type === 'finance.layout_capture') {
          wrappers.set(listener, event => event.replies.push(listener(event)));
          return add.call(this, type, wrappers.get(listener), options);
        }
        return add.call(this, type, listener, options);
      };
      window.removeEventListener = function (type, listener, options) {
        return remove.call(this, type, wrappers.get(listener) ?? listener, options);
      };
    });
    await tab.setViewportSize({ width: 1900, height: 1070 });
    await tab.goto('/market?symbol=AAPL&layout=pattern-explorer&ws=ws-mine');
    await expect(tab.locator('.layout-pane output')).toHaveText('$465.00', { timeout: 15000 });
    await tab.frameLocator('[data-panel="monthly-returns"]').getByRole('button', { name: /2025-05/ }).click();
    await expect(tab.locator('.history-return')).toContainText('2025-05-31');
    return sendLayoutQuestion(tab);
  }
  const [payload, second] = await Promise.all([openLayout(page), openLayout(other)]);
  expect(payload.additional_context.filter(c => c.type === 'skills')).toEqual([
    { type: 'skills', name: 'chart-layout', instruction: expect.stringContaining('Live inspection available') },
  ]);
  const instruction = payload.additional_context.find(c => c.type === 'skills').instruction;
  const context = JSON.parse(instruction.split('Visible data: ')[1]);
  expect(context.panes[0]).toMatchObject({ value: 0.0000005, price: { low: 0.0000004 } });
  expect(context.selectedPeriod.close).toBe(0.0000005);
  const [view] = payload.chart_views;
  expect(view.layout.windows).toHaveLength(1);
  const [from, to] = view.layout.windows[0];
  expect(Date.parse(from + 'Z')).toBeLessThanOrEqual(Date.UTC(2025, 4, 1));
  expect(to).toBe('2025-05-31T00:00:00');
  expect([view.from, view.to]).toEqual([from, to]);
  expect(view.layout.selection).toEqual({
    panel: 'monthly-returns', from: Date.UTC(2025, 4, 1) / 1000, to: Date.UTC(2025, 4, 31) / 1000,
  });
  expect(view.layout.manual).toEqual([false]);
  expect(second.chart_views[0].layout.id).toEqual(expect.any(String));
  expect(second.chart_views[0].layout.id).not.toBe(view.layout.id);
  // Distinct markers travel through the sandbox's own rasterizer. Neither
  // the DOM clone nor the report can supply them if compositing is skipped.
  const markers = { 'monthly-returns': [31, 47, 193], 'similar-periods': [219, 43, 71] };
  for (const [id, rgb] of Object.entries(markers)) {
    await page.frameLocator('[data-panel="' + id + '"]').locator('body').evaluate((body, color) => {
      const mark = document.createElement('div');
      mark.style.cssText = 'position:fixed;inset:45%;z-index:99;background:rgb(' + color.join(',') + ')';
      body.appendChild(mark);
    }, rgb);
  }
  const requestId = '69bff363-d125-4057-9ab6-8a013fd09928';
  await Promise.all([page, other].map(tab => tab.evaluate(async detail => {
    const event = new CustomEvent('finance.layout_capture', { detail });
    event.replies = [];
    window.dispatchEvent(event);
    if (!event.replies.length) throw Error('No layout listening for captures');
    await Promise.all(event.replies);
  }, { view_id: view.layout.id, request_id: requestId })));
  expect(uploads).toHaveLength(1);
  expect(uploads[0].tab).toBe(page);
  expect(uploads[0].request.url()).toMatch(new RegExp('/capture/' + requestId + '$'));
  const { png, report } = uploads[0].request.postDataJSON();
  expect(report).toContain('Monthly returns');
  expect(report).toContain('Similar periods');
  expect(report).not.toContain('Panel unavailable');
  expect(png).toMatch(/^data:image\/png;base64,/);
  const pixels = await panelPixels(page, png, Object.keys(markers));
  expect(pixels).toEqual(Object.values(markers).map(rgb => [...rgb, 255]));
});

test('a historical selection reads the last session of each pane before the trailing context', async ({ page }) => {
  const layout = {
    name: 'Mixed', arrangement: 'grid', sessions: 63,
    panes: [{ symbol: '$symbol', study: 'price' }, { symbol: 'BTC-USD', study: 'price' }],
    panels: ['monthly-returns'], onSelect: { 'monthly-returns': { before: 2, after: 5 } },
  };
  // BTC has a gap at the end of August. Reusing the equity index would read September.
  const btc = bars.filter(b => b.time !== Date.UTC(2026, 7, 31, 16)).map(({ time, open, high, low, close, volume }) => ({
    time: time - 16 * 3600000, open: open + 100, high: high + 100, low: low + 100, close: close + 100, volume,
  }));
  await mockAPI(page, {
    'GET /market-data/daily/stocks/AAPL': { data: bars },
    'GET /market-data/daily/stocks/BTC-USD': { data: btc, timezone: 'UTC' },
    'GET /users/me/market-layouts': route => route.fulfill({ json: [{ id: 'mixed', revision: 1, layout }] }),
  });
  await page.goto('/market?symbol=AAPL&layout=mixed');
  await page.frameLocator('[data-panel=monthly-returns]').locator('[data-choice="2026-08"]').click();
  await expect(page.locator('.layout-viewport')).toHaveAttribute('data-selection', 'monthly-returns', { timeout: 15000 });
  await expect(page.locator('.layout-pane output')).toHaveText(['$162.00', '$261.00']);
});

test('a UTC candle requests its own session for the volume profile', async ({ page }) => {
  const data = bars.map(b => ({ ...b, time: b.time - 16 * 3600000 }));
  const layout = { name: 'UTC profile', arrangement: 'stack', sessions: 20,
    panes: [{ symbol: '$symbol', study: 'price', candle: 'volume-profile' }] };
  await mockAPI(page, {
    'GET /users/me/market-layouts': r => r.fulfill({ json: [{ id: 'utc', revision: 1, layout }] }),
    'GET /market-data/daily/stocks/BTC-USD': { data, timezone: 'UTC' },
    'GET /market-data/intraday/stocks/BTC-USD': { data: [] },
  });
  const fine = page.waitForRequest(r => r.url().includes('/intraday/stocks/BTC-USD'));
  await page.goto('/market?symbol=BTC-USD&layout=utc');
  expect(new URL((await fine).url()).searchParams.get('to')).toBe('2026-09-18');
});

test('a custom panel draws in isolation, filters locally and selects native bars', async ({ page }) => {
  await page.clock.install();
  // Simulate a click queued against an earlier version of the bar table.
  await page.addInitScript(() => window.addEventListener('message', event => {
    if (event.data?.type === 'market:select' && event.data.start === 30) event.data.version--;
  }, true));
  const daily = Array.from({ length: 100 }, (_, i) => ({
    time: Date.UTC(2025, 0, i + 1, 16), open: 100 + i, high: 102 + i, low: 99 + i, close: 101 + i, volume: 1000,
  }));
  const layout = {
    name: 'Events', arrangement: 'stack', sessions: 63,
    panes: [{ symbol: '$symbol', study: 'price', ma: [20] }],
    panels: [{
      id: 'custom-events', title: 'My events',
      render: `
        if (typeof document !== 'undefined' || typeof localStorage !== 'undefined') throw Error('Expected a worker');
        ctx.fillStyle = bars.length > 100 ? '#173fc7' : '#666666';
        ctx.fillRect(0, 0, width, height);
        ctx.fillStyle = dark ? 'white' : 'black';
        ctx.fillText(symbol + bars[24].date, 20, 20);
        hit({x:0, y:0, w:150, h:40, label:state ? 'Inspect' : 'Filter ' + 'long label '.repeat(14),
          ...(state ? {start:24, end:29, value:{side:'up'}} : {value:true})});
        if (state) hit({x:155, y:0, w:120, h:40, label:'Other', start:24, end:29, value:{side:'down'}});
        if (state) hit({x:280, y:0, w:120, h:40, label:'Inspect', start:24, end:29, value:{side:'up', limit:undefined}});
        for (const x of [405, 530]) hit({x, y:0, w:120, h:40, label:'Duplicate', start:24, end:29, value:{side:'both'}});
        hit({x:110, y:50, w:100, h:40, label:'Stale', start:30, end:35, value:{side:'down'}});
        if (state?.side === 'up') hit({x:0, y:50, w:100, h:40, label:dark ? 'Applied dark' : 'Applied light', value:true});
      `,
    }],
    onSelect: { 'custom-events': { before: 8, after: 12, opacity: { before: 0.6, after: 0.3 } } },
  };
  await mockAPI(page, {
    'GET /workspaces': { workspaces: [WORKSPACE], total: 1, limit: 50, offset: 0 },
    'GET /market-data/daily/stocks/AAPL': r => r.fulfill({ json: { data: daily } }),
    'GET /users/me/market-layouts': route => route.fulfill({ json: [{ id: 'interactive', revision: 1, layout }] }),
  });
  await page.setViewportSize({ width: 1600, height: 950 });
  await page.goto('/market?symbol=AAPL&layout=interactive&ws=ws-mine');
  const panel = page.locator('.market-panel-frame');
  await expect(panel).toHaveAttribute('sandbox', 'allow-scripts', { timeout: 15000 });
  const filter = panel.contentFrame().getByRole('button', { name: /Filter/ });
  const target = await filter.boundingBox();
  await filter.hover();
  await expect(filter).toBeVisible();
  expect(await filter.boundingBox()).toEqual(target);
  await filter.click();
  const inspect = panel.contentFrame().getByRole('button', { name: 'Inspect' });
  // Activate a painted control during a live redraw, before the worker
  // can post its result. Capturing pixels still has to wait.
  await inspect.first().focus();
  const ready = await inspect.first().evaluate(button => {
    window.dispatchEvent(new Event('headchange'));
    const status = document.documentElement.dataset.ready;
    button.click();
    return status;
  });
  expect(ready).toBe('false');
  await expect(panel.contentFrame().getByRole('button', { name: 'Applied' })).toBeVisible();
  await expect(inspect.first()).toHaveAttribute('aria-pressed', 'true');
  await expect(inspect.last()).toHaveAttribute('aria-pressed', 'false');
  await expect(inspect.first()).toBeFocused();
  const rejected = await panel.contentFrame().getByRole('button', { name: 'Stale' }).evaluate(button =>
    new Promise(resolve => {
      function receive(event) {
        if (event.data?.type !== 'market:selection') return;
        window.removeEventListener('message', receive);
        resolve(!event.data.accepted);
      }
      window.addEventListener('message', receive);
      button.click();
    }));
  expect(rejected).toBe(true);
  await expect(panel.contentFrame().getByRole('status')).toHaveText('Data changed. Try again.');
  await expect(panel.contentFrame().getByRole('button', { name: 'Applied' })).toBeVisible();
  await expect(inspect.first()).toHaveAttribute('aria-pressed', 'true');
  const prior = await panel.getAttribute('data-version');
  daily.push({ ...daily.at(-1), time: daily.at(-1).time + 86400000 });
  await page.clock.fastForward(61000);
  await expect(panel).not.toHaveAttribute('data-version', prior);
  await expect(panel.contentFrame().locator('html')).toHaveAttribute('data-ready', 'true');
  await expect(panel.contentFrame().getByRole('button', { name: 'Applied' })).toBeVisible();
  await expect(inspect.first()).toHaveAttribute('aria-pressed', 'true');
  const mode = await switchTheme(page);
  await expect(panel.contentFrame().getByRole('button', { name: 'Applied ' + mode })).toBeVisible();
  await expect(inspect.first()).toHaveAttribute('aria-pressed', 'true');
  await expect(inspect.last()).toHaveAttribute('aria-pressed', 'false');
  await expect(panel.contentFrame().getByRole('button', { name: 'Other' })).toHaveAttribute('aria-pressed', 'false');
  await panel.contentFrame().getByRole('button', { name: 'Duplicate' }).last().click();
  await expect(panel.contentFrame().getByRole('status')).toHaveCount(0);
  await expect(panel.contentFrame().getByRole('heading')).toBeFocused();
  await expect(panel.contentFrame().getByRole('button', { pressed: true })).toHaveCount(0);
  const reset = page.locator('.history-return');
  await expect(reset).toContainText('2025-01-25 – 2025-01-30');
  await expect(page.locator('.layout-pane output')).toHaveText('$130.00');
  const plot = page.locator('.layout-plot');
  const size = await plot.boundingBox();
  await plot.hover({ position: { x: (size.width - 58) * 0.81, y: 60 } });
  await expect(page.locator('.layout-ohlc')).toContainText('2025-02');
  await reset.click();
  await expect(page.locator('.layout-pane output')).toHaveText('$200.00');
  await page.locator('.layout-switch').click();
  await page.getByRole('button', { name: 'Explore ideas with agent' }).click();
  await expect(page.getByRole('textbox', { name: 'Message to the agent' })).toHaveValue(/interactive layouts/);
  // Exercise the host's head and version handoff after the history rebuild.
  await expect(panel).toHaveAttribute('data-version', /^[1-9]\d*$/);
  await page.getByRole('button', { name: 'Capture chart' }).click();
  const attachment = page.locator('img[alt="Chart"]');
  await expect(attachment).toBeVisible();
  expect(await panelPixels(page, await attachment.getAttribute('src'), ['custom-events'])).toEqual([[23, 63, 199, 255]]);
});

test('overlapping custom panel captures each paint their requested quote before live updates resume', async ({ page }) => {
  const layout = {
    name: 'Quotes', arrangement: 'stack', sessions: 63, panes: [{ symbol: '$symbol', study: 'price' }],
    panels: [{ id: 'custom-price', title: 'Quote', render: `
      if (state === height) throw Error('Height rejected');
      const close = bars.at(-1).close;
      ctx.fillStyle = close === 182 ? '#00ff00' : close === 183 ? '#0000ff' : '#ff0000';
      ctx.fillRect(0, 0, width, height);
      hit({ x:0, y:0, w:80, h:40, label:'Price ' + close, value:height });
      hit({ x:90, y:0, w:80, h:40, label:state === 'valid' ? 'Applied' : 'Other', value:state === 'valid' ? null : 'valid' });
    ` }],
  };
  await mockAPI(page, {
    'GET /market-data/daily/stocks/AAPL': { data: bars },
    'GET /users/me/market-layouts': [{ id: 'quotes', revision: 1, layout }],
  });
  await page.goto('/market?symbol=AAPL&layout=quotes');
  const frame = page.locator('[data-panel=custom-price]');
  const panel = frame.contentFrame();
  await expect(panel.getByRole('button', { name: 'Price 180' })).toBeVisible({ timeout: 15000 });
  const pixels = await frame.evaluate(async (frame, timeout) => {
    const bar = close => ({ ...JSON.parse(frame.dataset.head), close });
    const tick = close => frame.contentWindow.postMessage({ type: 'market:head', bar: bar(close) }, '*');
    async function capture(close) {
      const png = await new Promise((resolve, reject) => {
        const timer = setTimeout(() => reject(Error('Missing panel capture')), timeout);
        window.addEventListener('message', function receive(event) {
          if (event.source !== frame.contentWindow || event.data?.id !== String(close)) return;
          window.removeEventListener('message', receive);
          clearTimeout(timer);
          resolve(event.data.png);
        });
        frame.contentWindow.postMessage({
          type: 'market:capture', id: String(close), head: JSON.stringify(bar(close)), version: Number(frame.dataset.version),
        }, '*');
      });
      if (!png) return null;
      const image = new Image();
      image.src = png;
      await image.decode();
      const ctx = document.createElement('canvas').getContext('2d');
      ctx.drawImage(image, -image.width / 2, -image.height / 2);
      return [...ctx.getImageData(0, 0, 1, 1).data];
    }
    tick(181);
    tick(182);
    const first = capture(182);
    tick(183);
    const second = capture(183);
    tick(184);
    return Promise.all([first, second]);
  }, PANEL_CAPTURE_MS);
  expect(pixels).toEqual([[0, 255, 0, 255], [0, 0, 255, 255]]);
  const newest = panel.getByRole('button', { name: 'Price 184' });
  await expect(newest).toBeVisible();
  const other = panel.getByRole('button', { name: 'Other' });
  const applied = panel.getByRole('button', { name: 'Applied' });
  await other.click();
  await expect(applied).toBeVisible();
  // The error must not shrink the observed surface and induce another draw.
  const surface = panel.locator('#surface');
  const height = await surface.evaluate(el => el.clientHeight);
  await newest.click();
  await expect.poll(() => surface.evaluate(el => {
    const error = el.ownerDocument.querySelector('#filter-error');
    return [error.getClientRects().length > 0 && error.textContent, el.clientHeight];
  })).toEqual(['Error: Height rejected', height]);
  await expect(panel.locator('html')).toHaveAttribute('data-ready', 'true');
  await expect(applied).toBeVisible();
  await applied.click();
  await expect(other).toBeVisible();
  await expect(panel.getByRole('status')).toHaveCount(0);
});

test('a rejected custom render keeps the previous dates, filter and pressed action together', async ({ page }) => {
  const layout = {
    name: 'Events', arrangement: 'stack', sessions: 63, panes: [{ symbol: '$symbol', study: 'price' }],
    panels: [{ id: 'custom-events', title: 'Events', render: `
      if (state === 'bad') throw Error('Filter failed');
      if (state === 'two' && bars.at(-1).close === 181) throw Error('Quote changed');
      hit({x:0, y:0, w:80, h:44, label:'First', start:3, end:10, value:'one'});
      hit({x:90, y:0, w:80, h:44, label:'Throw', start:12, end:18, value:'bad'});
      hit({x:180, y:0, w:80, h:44, label:'Invalid', start:12, end:18, value:'blank'});
      hit({x:0, y:50, w:80, h:44, label:'Second', start:12, end:18, value:'two'});
      if (state) hit({x:90, y:50, w:80, h:44, label:state === 'blank' ? '   ' : state, value:null});
    ` }],
  };
  await mockAPI(page, {
    'GET /users/me/market-layouts': [{ id: 'events', revision: 1, layout }],
    'GET /market-data/daily/stocks/AAPL': { data: bars },
  });
  await page.goto('/market?symbol=AAPL&layout=events');
  const panel = page.frameLocator('[data-panel=custom-events]');
  const button = name => panel.getByRole('button', { name, exact: true });
  const dates = page.locator('.history-return');
  await page.locator('[data-panel=custom-events]').evaluate(frame => {
    window.selections = [];
    window.addEventListener('message', ({ source, data }) => {
      if (source === frame.contentWindow && data?.type === 'market:select') window.selections.push([data.start, data.end]);
    });
  });
  await button('First').click();
  await expect(button('one')).toBeVisible();
  await expect(dates).toContainText('2026-07-04 – 2026-07-11');
  for (const [name, error] of [['Throw', 'Filter failed'], ['Invalid', 'a label']]) {
    await button(name).click();
    await expect(panel.getByRole('status')).toContainText(error);
    await expect(panel.locator('html')).toHaveAttribute('data-ready', 'true');
    await expect(button('')).toHaveCount(0);
    await expect(button('one')).toBeVisible();
    await expect(button('First')).toHaveAttribute('aria-pressed', 'true');
    await expect(dates).toContainText('2026-07-04 – 2026-07-11');
    expect(await page.evaluate(() => window.selections)).toEqual([[3, 10]]);
  }
  // Deliver a new quote in the same turn as the click, before the worker
  // can return its successful render for the previous close.
  const head = JSON.parse(await page.locator('[data-panel=custom-events]').getAttribute('data-head'));
  await button('Second').evaluate((btn, bar) => {
    btn.click();
    window.dispatchEvent(new MessageEvent('message', {
      source: parent, data: { type: 'market:head', bar: { ...bar, close: 181 } },
    }));
  }, head);
  await expect(panel.getByRole('status')).toContainText('Quote changed');
  await expect(panel.locator('html')).toHaveAttribute('data-ready', 'true');
  await expect(button('First')).toHaveAttribute('aria-pressed', 'true');
  expect(await page.evaluate(() => window.selections)).toEqual([[3, 10]]);
  await button('Second').evaluate((btn, bar) => window.dispatchEvent(new MessageEvent('message', {
    source: parent, data: { type: 'market:head', bar },
  })), head);
  await expect(panel.locator('html')).toHaveAttribute('data-ready', 'true');
  await button('Second').click();
  await expect(button('two')).toBeVisible();
  await expect(button('Second')).toHaveAttribute('aria-pressed', 'true');
  await expect(dates).toContainText('2026-07-13 – 2026-07-19');
  expect(await page.evaluate(() => window.selections)).toEqual([[3, 10], [12, 18]]);

  // Append a session in the same task as the click, before the worker can reply.
  const updated = [...bars, { ...bars.at(-1), time: bars.at(-1).time + 86400000 }];
  await button('First').evaluate((btn, history) => {
    btn.click();
    window.dispatchEvent(new MessageEvent('message', {
      source: parent, data: { type: 'market:history', version: 1, bars: history },
    }));
  }, updated.map(({ time, ...bar }) => ({ ...bar, date: new Date(time).toISOString().slice(0, 10) })));
  await expect(panel.getByRole('status')).toHaveText('Data changed. Try again.');
  await expect(panel.locator('html')).toHaveAttribute('data-ready', 'true');
  await expect(button('two')).toBeVisible();
  await expect(button('Second')).toHaveAttribute('aria-pressed', 'true');
  await expect(dates).toContainText('2026-07-13 – 2026-07-19');
  expect(await page.evaluate(() => window.selections)).toEqual([[3, 10], [12, 18]]);
});

test('history rebuilds preserve the lookback and the selected custom action', async ({ page }) => {
  await page.clock.install();
  const layout = {
    name: 'Events', arrangement: 'stack', sessions: 63, panes: [{ symbol: '$symbol', study: 'price' }],
    panels: ['similar-periods', { id: 'custom-events', title: 'Events', render: `
      hit({x:0, y:0, w:80, h:40, label:'Range', start:3, end:10});
      hit({x:0, y:50, w:80, h:40, label:'Filtered', start:3, end:10, value:new Map([['side','up']])});
      const value = new Set(['down']);
      if (!(state instanceof Set)) value[Symbol.iterator] = function* () { yield 'up'; };
      hit({x:100, y:50, w:80, h:40, label:'Set', start:3, end:10, value});
      hit({x:200, y:50, w:80, h:40, label:'Pattern', start:3, end:10, value:/up/i});
      hit({x:300, y:50, w:80, h:40, label:'Bytes', start:3, end:10, value:new Uint8Array([1,2])});
      if (!state || state instanceof Map || state instanceof Set || state instanceof RegExp) hit({x:100, y:0, w:80, h:40, label:'Order', start:5, end:8, value:{first:1,second:2}});
      hit({x:200, y:0, w:80, h:40, label:'Order', start:5, end:8, value:{second:2,first:1}});
      if (state) hit({x:300, y:0, w:80, h:40, label:state instanceof Map ? state.get('side') : state instanceof Set ? [...state][0] : state instanceof RegExp || ArrayBuffer.isView(state) ? String(state) : Object.keys(state)[0], value:null});
    ` }],
  };
  let revision = 1;
  await mockAPI(page, {
    'GET /users/me/market-layouts': [{ id: 'events', revision: 1, layout }],
    'GET /market-data/daily/stocks/AAPL': route => route.fulfill({ json: {
      data: revision % 2 === 0 ? bars.filter((_, i) => i !== 10) : bars, cache: { revision },
    } }),
  });
  await page.goto('/market?symbol=AAPL&layout=events');
  const panel = page.frameLocator('[data-panel=custom-events]');
  const similar = page.frameLocator('[data-panel=similar-periods]');
  const lookback = similar.getByRole('button', { name: '10', exact: true });
  await lookback.click();
  await expect(lookback).toHaveAttribute('aria-pressed', 'true');
  const reset = page.locator('.history-return');
  for (const [name, filter] of [['Range'], ['Filtered', 'up'], ['Set', 'down'], ['Bytes', '1,2'], ['Pattern', '/up/i']]) {
    const action = panel.getByRole('button', { name, exact: true });
    await action.press('Enter');
    if (filter) await expect(panel.getByRole('button', { name: filter })).toBeVisible();
    await expect(action).toBeFocused();
    await expect(action).toHaveAttribute('aria-pressed', 'true');
    await expect(reset).toContainText('2026-07-04 – 2026-07-11');
    revision++;
    await page.clock.fastForward(61000);
    await expect(reset).toHaveCount(0);
    await expect(action).toHaveAttribute('aria-pressed', 'false');
    revision++;
    await page.clock.fastForward(61000);
    await expect(reset).toContainText('2026-07-04 – 2026-07-11');
    await expect(action).toHaveAttribute('aria-pressed', 'true');
    await expect(panel.getByRole('button', { pressed: true })).toHaveCount(1);
    await expect(lookback).toHaveAttribute('aria-pressed', 'true');
  }
  await reset.click();
  await expect(panel.getByRole('button', { pressed: true })).toHaveCount(0);

  const order = panel.getByRole('button', { name: 'Order' });
  await order.first().press('Enter');
  await expect(panel.getByRole('button', { name: 'first' })).toBeVisible();
  await expect(order).toHaveAttribute('aria-pressed', 'false');
  await expect(panel.getByRole('heading')).toBeFocused();
});

test('the chart remembers the candle type and each volume toggle', async ({ page }) => {
  await mockAPI(page, { 'GET /market-data/daily/stocks/AAPL': { data: bars } });
  await page.setViewportSize({ width: 1850, height: 1000 });
  await page.goto('/market?symbol=AAPL');
  const picker = page.getByRole('button', { name: /Candle type and volume/ });
  await expect(picker).toHaveAttribute('title', /Standard · Volume bars/, { timeout: 15000 });
  await picker.click();
  const menu = page.locator('.price-menu');
  for (const name of ['Hollow', 'OHLC bars', 'Heikin-Ashi']) {
    const item = menu.getByRole('button', { name, exact: true });
    await item.click();
    await expect(item).toHaveAttribute('aria-pressed', 'true');
  }
  for (const name of ['Volume bars', 'Volume profile', 'Volume bubbles']) {
    await menu.getByRole('checkbox', { name: new RegExp(name) }).click();
  }
  await page.keyboard.press('Escape');
  await expect(picker).toHaveAttribute('title', /Heikin-Ashi · Volume profile · Volume bubbles$/);
  await page.reload();
  await expect(picker).toHaveAttribute('title', /Heikin-Ashi · Volume profile · Volume bubbles$/, { timeout: 15000 });
  await picker.click();
  await expect(menu.getByRole('checkbox', { name: /Volume bars/ })).not.toBeChecked();
  await expect(menu.getByRole('checkbox', { name: /Volume profile/ })).toBeChecked();
  await expect(menu.getByRole('checkbox', { name: /Volume bubbles/ })).toBeChecked();
  await menu.getByRole('button', { name: 'Volume profile candles' }).click();
  await page.keyboard.press('Escape');
  const intervals = page.locator('.interval-selector--intervals');
  await intervals.getByRole('button', { name: '1m', exact: true }).click();
  await expect(picker).toHaveAttribute('title', /Standard · Volume profile · Volume bubbles/);
  await picker.click();
  await expect(menu.getByRole('button', { name: /Volume profile candles/ })).toBeDisabled();
  await expect(menu.getByRole('button', { name: 'Standard' })).toHaveAttribute('aria-pressed', 'true');
  await menu.getByRole('checkbox', { name: /Volume bars/ }).click();
  await page.keyboard.press('Escape');
  expect(JSON.parse(await storedPref(page, 'priceStyle'))).toEqual({
    candle: 'volume-profile', volumeOverlays: ['profile', 'bubbles', 'session'],
  });
  await intervals.getByRole('button', { name: '1D', exact: true }).click();
  await expect(picker).toHaveAttribute('title', /Volume profile candles .*Volume bars/);
});

test('one-minute layout chat describes the drawn candles and sends UTC replay coordinates', async ({ page }) => {
  const layout = {
    name: 'Minutes', arrangement: 'stack', sessions: 20, timeframe: '1min',
    panes: [{ symbol: '$symbol', study: 'price', candle: 'volume-profile' }],
  };
  const data = Array.from({ length: 20 }, (_, i) => ({
    time: Date.UTC(2026, 11, 1, 14, 30 + i), open: 100, high: 102, low: 99, close: 101, volume: 50,
  }));
  await page.clock.setFixedTime(new Date('2026-12-01T14:50:00Z'));
  await mockAPI(page, {
    'GET /workspaces': { workspaces: [WORKSPACE], total: 1, limit: 50, offset: 0 },
    'GET /users/me/market-layouts': route => route.fulfill({ json: [{ id: 'minutes', revision: 1, layout }] }),
    'GET /market-data/intraday/stocks/AAPL': { data },
  });
  await page.setViewportSize({ width: 1800, height: 1100 });
  await page.goto('/market?symbol=AAPL&layout=minutes&ws=ws-mine');
  await expect(page.locator('.layout-pane output')).toHaveText('$101.00', { timeout: 15000 });
  await expect(page.locator('.layout-date')).toHaveText('2026-12-01 09:49');
  const payload = await sendLayoutQuestion(page);
  const instruction = payload.additional_context.find(c => c.type === 'skills').instruction;
  const context = JSON.parse(instruction.split('Visible data: ')[1]);
  expect(context.panes[0]).toMatchObject({ candle: 'standard', asOf: '2026-12-01T09:49' });
  expect(payload.chart_views[0].to).toBe('2026-12-01T09:49:00');
  expect(payload.chart_views[0].layout.windows[0][1]).toBe('2026-12-01T14:49:00');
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
  await expect(picker).toHaveText('1D');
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
  await expect(picker).toHaveAttribute('title', /OHLC bars · Volume profile · Volume bubbles$/);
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
  await expect(badge).toHaveText('Mixed');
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
