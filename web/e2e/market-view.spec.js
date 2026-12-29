import { test, expect, mockAPI } from './fixtures.js';
import { WORKSPACE, storedPref, bars, hasMagenta } from './market-view-helpers.js';

const showRsi = (page) => page.addInitScript(() =>
  localStorage.setItem('market-chart:rsi', JSON.stringify({ period: 14, shown: true })));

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

test('the TradingView chart is offered only to a user who turned it on', async ({ page }) => {
  // One picked it before it was opt-in: the stored pick alone must not open it.
  await page.addInitScript(() => localStorage.setItem('market-chart:chartMode', JSON.stringify('tradingview')));
  await page.route('https://s3.tradingview.com/**', (route) => route.abort());
  let features = [{ key: 'tradingview_chart', enabled: false }];
  await mockAPI(page, {
    'GET /features': (route) => route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify({ features }) }),
    'GET /market-data/daily/stocks/AAPL': { data: bars },
  });
  await page.setViewportSize({ width: 2200, height: 1000 });
  const read = page.waitForResponse('**/api/v1/features');
  await page.goto('/market?symbol=AAPL');
  await read;
  await expect(page.locator('.light-chart-visible')).toBeVisible();
  await expect(page.locator('.chart-mode-switcher')).toHaveCount(0);

  features = [{ key: 'tradingview_chart', enabled: true }];
  await page.reload();
  const modes = page.locator('.chart-mode-switcher .interval-btn');
  await expect(modes).toHaveText(['Built-in', 'TradingView']);
  await expect(page.locator('.light-chart-hidden')).toHaveCount(1);
  await modes.first().click();
  await expect(page.locator('.light-chart-visible')).toBeVisible();
  await expect(page.locator('.chart-indicators')).toContainText(/MA20: \d/);

  // The embed cannot be captured, so the picture sent is the built-in chart's and says so.
  await modes.last().click();
  await page.getByRole('button', { name: 'Capture chart' }).click();
  await expect(page.locator('img[src^="data:image/jpeg"]').first()).toBeVisible();
  await page.route('**/threads/**/messages', (route) => route.fulfill({ status: 200, contentType: 'text/event-stream', body: '' }));
  const sent = page.waitForRequest((r) => r.method() === 'POST' && r.url().endsWith('/messages'));
  const composer = page.getByRole('textbox', { name: 'Message to the agent' });
  await composer.fill('What do you see?');
  await composer.press('Enter');
  const image = (await sent).postDataJSON().additional_context.find((c) => c.type === 'image');
  expect(image.description).toContain("Chart mode: standard · session (the app's built-in chart; the user has the TradingView chart open");
});

test('hiding market chat gives the chart the whole row and keeps the draft', async ({ page }) => {
  await mockAPI(page, { 'GET /market-data/daily/stocks/AAPL': { data: bars } });
  await page.setViewportSize({ width: 950, height: 800 });
  await page.goto('/market?symbol=AAPL');
  const composer = page.getByRole('textbox', { name: 'Message to the agent' });
  const hide = page.getByRole('button', { name: 'Hide chat', exact: true });
  const show = page.getByRole('button', { name: 'Show chat', exact: true });
  await composer.fill('Keep this draft');
  const panel = page.locator('.market-right-panel');
  const width = (await panel.boundingBox()).width;
  await hide.click();
  await expect(panel).toBeHidden();
  await expect(page.locator('.market-resize-handle')).toBeHidden();
  const row = await page.locator('.market-content-wrapper').boundingBox();
  expect((await page.locator('.market-left-panel').boundingBox()).width).toBe(row.width);
  await show.click();
  await expect(composer).toHaveValue('Keep this draft');
  expect((await panel.boundingBox()).width).toBe(width);
  await hide.click();
  await page.reload();
  await expect(show).toBeVisible({ timeout: 15000 });
  await page.locator('.layout-switch').click();
  await page.getByRole('button', { name: 'Explore ideas with agent' }).click();
  await expect(composer).toBeVisible();
  await expect(composer).toHaveValue(/interactive layouts/);
});

test('the company overview never squeezes the chart away, whatever the chat and window take', async ({ page }) => {
  const days = Array.from({ length: 400 }, (_, i) => ({
    time: Date.UTC(2025, 6, i + 1, 16), open: 100 + i, high: 102 + i, low: 99 + i, close: 101 + i, volume: 1000,
  }));
  await mockAPI(page, {
    'GET /market-data/daily/stocks/AAPL': route => route.fulfill({
      json: { data: new URL(route.request().url()).searchParams.has('to') ? [] : days },
    }),
  });
  await page.setViewportSize({ width: 1440, height: 800 });
  await page.goto('/market?symbol=AAPL');
  const plot = page.locator('.chart-wrapper');
  const tooltip = page.locator('.crosshair-tooltip-grid');
  // A little left of the middle, where the default view puts the latest bar.
  const candleInView = async () => {
    const { width } = await plot.boundingBox();
    await expect(async () => {
      await page.mouse.move(0, 0);
      await plot.hover({ position: { x: width * 0.3, y: 80 } });
      await expect(tooltip).toBeVisible({ timeout: 500 });
    }).toPass({ timeout: 15000 });
  };
  await candleInView();

  const chart = page.locator('.market-chart-container');
  const overview = page.locator('.company-overview-panel');
  const toggle = page.getByRole('button', { name: 'Company Overview', exact: true });
  await toggle.click();
  await expect(overview).toBeVisible();
  await candleInView();

  // Beside the chart where both fit, over it (sharing its span) where not.
  const layout = async () => {
    const [c, o] = [await chart.boundingBox(), await overview.boundingBox()];
    return { width: Math.round(c.width), beside: o.x + o.width <= c.x + 1 };
  };
  for (const width of [1440, 1280, 1100, 1024, 960, 854, 768]) {
    await page.setViewportSize({ width, height: 800 });
    const area = (await page.locator('.market-chart-area').boundingBox()).width;
    await expect.poll(async () => (await layout()).beside).toBe(area >= 610);
    expect((await layout()).width).toBeGreaterThanOrEqual(Math.min(310, Math.floor(area)));
    // Neither button is under another panel: a trial click fails if it is.
    await overview.getByRole('button', { name: 'Close' }).click({ trial: true });
    await page.getByRole('button', { name: 'Hide chat', exact: true }).click({ trial: true });
  }

  // Dragging the chat as wide as it goes moves the panel over the chart.
  await page.setViewportSize({ width: 1440, height: 800 });
  await expect.poll(async () => (await layout()).beside).toBe(true);
  const handle = await page.locator('.market-resize-handle').boundingBox();
  await page.mouse.move(handle.x + 2, 400);
  await page.mouse.down();
  await page.mouse.move(300, 400, { steps: 8 });
  await page.mouse.up();
  expect((await layout()).width).toBeGreaterThanOrEqual(310);
  await overview.getByRole('button', { name: 'Close' }).click();
  await expect(overview).toBeHidden();
  await candleInView();
});

test('five daily bars stay near 80% and show the first date only after an empty page', async ({ page }) => {
  let release;
  const pending = new Promise(resolve => { release = resolve; });
  let pages = 0;
  await mockAPI(page, {
    'GET /market-data/daily/stocks/AAPL': async route => {
      if (!new URL(route.request().url()).searchParams.has('to')) {
        return route.fulfill({ json: { data: bars.slice(0, 5) } });
      }
      pages++;
      await pending;
      return route.fulfill({ json: { data: [] } });
    },
  });
  await page.setViewportSize({ width: 1550, height: 920 });
  await page.goto('/market?symbol=AAPL&tf=1day');
  const chart = page.locator('.chart-wrapper');
  const marker = chart.getByText('Loaded from');
  try {
    await expect(chart.locator('.shimmer-sweep')).toHaveText('Loading earlier prices…', { timeout: 15000 });
    await expect(marker).toHaveCount(0);
  } finally {
    release();
  }
  await expect(marker).toContainText('Jul 1, 2026');
  const plot = chart.locator('.tv-lightweight-charts tr').first().locator('td').nth(1);
  async function checkLast() {
    await expect.poll(async () => {
      const area = await plot.boundingBox();
      const start = await marker.boundingBox();
      return Math.abs(start.x + start.width + 150 - area.x - area.width * 0.8);
    }).toBeLessThan(6);
    const box = await plot.boundingBox();
    await plot.hover({ position: { x: Math.round(box.width * 0.8) - 15, y: 80 } });
    await expect(page.locator('.crosshair-tooltip-grid')).toContainText('105.00');
  }
  await checkLast();
  await page.getByRole('button', { name: 'Hide chat', exact: true }).click();
  await checkLast();
  await page.mouse.down();
  await page.mouse.move(1500, 250, { steps: 10 });
  await page.mouse.up();
  await checkLast();
  await page.locator('.range-btn').filter({ hasText: 'All' }).click();
  await checkLast();
  expect(pages).toBe(1);
});

test('an unavailable or truncated page stays retryable until the requested window loads', async ({ page }) => {
  let pages = 0;
  await mockAPI(page, {
    'GET /market-data/daily/stocks/AAPL': route => {
      if (!new URL(route.request().url()).searchParams.has('to')) {
        return route.fulfill({ json: { data: bars.slice(0, 5) } });
      }
      pages++;
      if (pages === 1) return route.fulfill({ status: 503, json: { detail: 'Unavailable' } });
      if (pages === 2) return route.fulfill({ json: { data: [], truncated: true } });
      return route.fulfill({ json: { data: [], cache: { complete: false } } });
    },
  });
  await page.goto('/market?symbol=AAPL&tf=1day');
  const retry = page.getByRole('button', { name: 'Retry older data' });
  const marker = page.getByText('Loaded from');
  // The lazy chart can take longer to mount than a retry takes to complete.
  await expect.poll(() => pages, { timeout: 15000 }).toBe(1);
  for (const attempt of [1, 2]) {
    await expect(retry).toBeVisible();
    await expect(marker).toHaveCount(0);
    expect(pages).toBe(attempt);
    await retry.click();
    await expect.poll(() => pages).toBe(attempt + 1);
  }
  await expect(marker).toContainText('Jul 1, 2026');
  await expect(retry).toBeHidden();
});

test('retry refreshes the daily series when older prices use a different basis', async ({ page }) => {
  let loads = 0;
  await mockAPI(page, {
    'GET /market-data/daily/stocks/AAPL': route => {
      const older = new URL(route.request().url()).searchParams.has('to');
      if (!older && ++loads === 2) return route.fulfill({ status: 503, json: { detail: 'Unavailable' } });
      return route.fulfill({ json: {
        data: older ? [] : bars.slice(0, 5),
        price_treatment: older || loads > 1 ? 'split_adjusted' : 'raw',
      } });
    },
  });
  await page.goto('/market?symbol=AAPL&tf=1day');
  const retry = page.getByRole('button', { name: 'Retry older data' });
  await expect(retry).toBeVisible({ timeout: 15000 });
  expect(loads).toBe(1);
  await retry.click();
  const reload = page.locator('.chart-error').getByRole('button', { name: 'Retry' });
  await expect(reload).toBeVisible();
  expect(loads).toBe(2);
  await reload.click();
  await expect(page.getByText('Loaded from')).toContainText('Jul 1, 2026');
  expect(loads).toBe(3);
  await expect(retry).toBeHidden();
});

test('short linked daily panes find older sessions across a multi-year gap', async ({ page }) => {
  const daily = route => {
    const { from, to } = Object.fromEntries(new URL(route.request().url()).searchParams);
    const older = { ...bars[0], time: Date.UTC(2023, 6, 3, 16) };
    const data = to > '2026-07-01' ? bars.slice(0, 4)
      : from <= '2023-07-03' && to >= '2023-07-03' ? [older] : [];
    return route.fulfill({ json: { data } });
  };
  await mockAPI(page, {
    'GET /market-data/daily/stocks/AAPL': daily,
    'GET /market-data/daily/stocks/SPY': daily,
  });
  await page.setViewportSize({ width: 1800, height: 900 });
  await page.goto('/market?symbol=AAPL&layout=trend-vs-market');
  const plots = page.locator('.layout-plot');
  await expect(plots.first().getByText('Loaded from')).toContainText('Jul 3, 2023', { timeout: 15000 });
  await expect.poll(() => plots.evaluateAll(nodes => nodes.map(node => Math.round(Number(node.dataset.spacing))))).toEqual([30, 30, 30, 30]);
});

test('longer history stays against the left edge after resizing and dragging into the past', async ({ page }) => {
  await page.clock.install();
  let pages = 0;
  await mockAPI(page, {
    'GET /market-data/daily/stocks/AAPL': route => {
      const older = new URL(route.request().url()).searchParams.has('to');
      if (older) pages++;
      return route.fulfill({ json: { data: older ? [] : bars } });
    },
  });
  await page.setViewportSize({ width: 2100, height: 900 });
  await page.goto('/market?symbol=AAPL');
  await expect.poll(() => pages, { timeout: 15000 }).toBe(1);
  const plot = page.locator('.chart-wrapper');
  const first = async () => {
    await plot.hover({ position: { x: 3, y: 80 } });
    await expect(page.locator('.crosshair-tooltip-grid')).toContainText('100.00');
  };
  await first();
  await page.getByRole('button', { name: 'Hide chat', exact: true }).click();
  await first();
  await page.mouse.down();
  await page.mouse.move(900, 250, { steps: 10 });
  await page.mouse.up();
  await first();
  await page.locator('.range-btn').filter({ hasText: 'All' }).click();
  // Allow the range-change debounce to fire before counting repeated pages.
  await page.clock.runFor(450);
  expect(pages).toBe(1);
});

test('a 151-session daily chart shows its start inside the plot until the first candle leaves view', async ({ page }) => {
  const data = Array.from({ length: 151 }, (_, i) => ({
    ...bars[i % bars.length], time: Date.UTC(2026, 4, 14 + i + 2 * Math.floor((i + 3) / 5), 16),
  }));
  await mockAPI(page, {
    'GET /market-data/daily/stocks/CBRS': route => route.fulfill({
      json: { data: new URL(route.request().url()).searchParams.has('to') ? [] : data },
    }),
  });
  await page.setViewportSize({ width: 3400, height: 1100 });
  await page.goto('/market?symbol=CBRS&tf=1day');
  const plot = page.locator('.chart-wrapper');
  const marker = plot.getByText('Loaded from');
  const checkStart = async () => {
    await expect(marker).toContainText('May 14, 2026', { timeout: 15000 });
    // An element can pass toBeVisible even when its chart clips it completely.
    await expect(marker).toBeInViewport({ ratio: 1 });
    const left = (await marker.boundingBox()).x - (await plot.boundingBox()).x;
    expect(left).toBeGreaterThanOrEqual(0);
    expect(left).toBeLessThan(20);
  };
  await checkStart();
  await page.setViewportSize({ width: 1520, height: 850 });
  await page.locator('.range-btn').filter({ hasText: /^6M$/ }).click();
  await expect(marker).toHaveCount(0);
  await page.locator('.range-btn').filter({ hasText: /^All$/ }).click();
  await checkStart();
});

test('the crosshair reads the hovered volume even when the histogram is hidden', async ({ page }) => {
  const data = bars.map((bar, i) => ({ ...bar, volume: i === 0 ? 3650800 : 0 }));
  await mockAPI(page, {
    'GET /market-data/daily/stocks/CBRS': route => route.fulfill({
      json: { data: new URL(route.request().url()).searchParams.has('to') ? [] : data },
    }),
  });
  await page.setViewportSize({ width: 2100, height: 900 });
  await page.goto('/market?symbol=CBRS&tf=1day');
  const plot = page.locator('.chart-wrapper');
  await expect(plot.getByText('Loaded from')).toBeInViewport({ timeout: 15000 });
  const volume = plot.locator('.crosshair-tooltip-row').first().locator('span').last();
  await plot.hover({ position: { x: 3, y: 80 } });
  await expect(volume).toHaveText('3.65M');
  await plot.hover({ position: { x: 80, y: 80 } });
  await expect(volume).toHaveText('0');
  await page.getByRole('button', { name: /Candle type and volume/ }).click();
  await page.locator('.price-menu').getByRole('checkbox', { name: /Volume bars/ }).click();
  await page.keyboard.press('Escape');
  await plot.hover({ position: { x: 3, y: 80 } });
  await expect(volume).toHaveText('3.65M');
});

test('daily FX uses the UTC trading date and keeps pip precision across the header and chart', async ({ page }) => {
  const data = bars.map((_, i) => ({
    time: Date.UTC(2026, 6, i + 1), open: 1.0732, high: 1.0741, low: 1.073, close: 1.0733, volume: 0, volume_missing: true,
  }));
  await mockAPI(page, {
    'GET /market-data/daily/stocks/EURUSD': route => route.fulfill({
      json: { data: new URL(route.request().url()).searchParams.has('to') ? [] : data, display_decimals: 4, timezone: 'UTC' },
    }),
    'GET /market-data/snapshots/stocks': { snapshots: [
      { symbol: 'EURUSD', price: 1.0733, asset_class: 'fx', currency: 'USD', volume: null },
    ] },
  });
  await page.setViewportSize({ width: 2100, height: 900 });
  await page.goto('/market?symbol=EURUSD&tf=1day');
  const plot = page.locator('.chart-wrapper');
  await expect(plot.getByText('Loaded from')).toBeInViewport({ timeout: 15000 });
  await expect(page.locator('.legend-lead-price')).toHaveText('1.0733');
  await expect(page.locator('.legend-lead-change')).toHaveText('—');
  await expect(page.locator('.chart-indicators')).toContainText('MA20: 1.0733');
  await plot.hover({ position: { x: 3, y: 80 } });
  await expect(plot.locator('.crosshair-tooltip-date')).toHaveText('Jul 1, 2026');
  await expect(plot.locator('.crosshair-tooltip-row').first().locator('span').last()).toHaveText('—');
});

test('an unavailable interval clears the previous moving averages', async ({ page }) => {
  await mockAPI(page, {
    'GET /market-data/daily/stocks/CBRS': { data: bars },
    'GET /market-data/intraday/stocks/CBRS': { data: [] },
  });
  await page.setViewportSize({ width: 2100, height: 900 });
  await page.goto('/market?symbol=CBRS&tf=1day');
  const values = page.locator('.chart-indicators');
  await expect(values).toContainText('MA20: 170.50', { timeout: 15000 });
  await page.locator('.interval-btn').filter({ hasText: /^1m$/ }).click();
  await expect(page.locator('.chart-error')).toBeVisible();
  await expect(values).toContainText('MA20: —');
  await expect(values).toContainText('MA50: —');
});

test('the next poll recovers a failed minute chart and resumes older history', async ({ page }) => {
  let reads = 0;
  const data = bars.slice(0, 30).map((bar, i) => ({ ...bar, time: Date.UTC(2026, 11, 17, 15, i) }));
  await mockAPI(page, {
    'GET /market-data/intraday/stocks/CBRS': route => {
      reads++;
      if (reads === 1) return route.fulfill({ status: 503, json: { detail: 'Unavailable' } });
      return route.fulfill({ json: { data: reads === 2 ? data : [] } });
    },
  });
  await page.setViewportSize({ width: 2100, height: 900 });
  await page.goto('/market?symbol=CBRS&tf=1min');
  await expect(page.locator('.chart-error')).toBeVisible({ timeout: 15000 });
  await page.evaluate(() => document.dispatchEvent(new Event('visibilitychange')));
  await expect(page.locator('.chart-indicators')).toContainText('MA20: 120.50');
  await expect(page.locator('.chart-error')).toBeHidden();
  await expect.poll(() => reads).toBeGreaterThan(2);
});

test('a live second extends the loaded minute and its indicators match a full recalculation', async ({ page }) => {
  const data = bars.map((bar, i) => ({ ...bar, time: Date.UTC(2026, 11, 17, 15, i), volume: 900 }));
  const now = data.at(-1).time + 30000;
  await page.clock.setFixedTime(new Date(now));
  let socket;
  await page.route('**/ws/v1/market-data/status', route => route.fulfill({ json: { enabled: true } }));
  await page.routeWebSocket(/\/market-data\/aggregates\//, ws => {
    ws.onMessage(message => {
      if (JSON.parse(message).symbols?.includes('CBRS')) socket = ws;
    });
  });
  let release;
  const pending = new Promise(resolve => { release = resolve; });
  await mockAPI(page, {
    'GET /market-data/intraday/stocks/CBRS': { data, cache: { market_phase: 'open' } },
    'GET /market-data/bars/CBRS': async route => {
      await pending;
      return route.fulfill({ json: { series: { header: {}, records: [{ ...data.at(-1), volume: 905, low: 168, close: 170 }] } } });
    },
  });
  await page.setViewportSize({ width: 2100, height: 900 });
  await showRsi(page);
  await page.goto('/market?symbol=CBRS&tf=1min');
  const values = page.locator('.chart-indicators');
  await expect(values).toContainText('MA20: 170.50', { timeout: 15000 });
  await expect.poll(() => !!socket).toBe(true);
  await page.locator('.range-btn').filter({ hasText: /^1D$/ }).click();
  const send = time => socket.send(JSON.stringify({ type: 'aggregate',
    data: { symbol: 'CBRS', time, open: 170, high: 170.5, low: 169.5, close: 170, volume: 5 },
  }));
  send(now);
  const verify = async () => {
    await expect(values).toContainText('MA20: 170.00');
    await expect(values).toContainText('RSI (14): 59');
  };
  await verify();
  const plot = page.locator('.chart-wrapper .tv-lightweight-charts tr').first().locator('td').nth(1);
  // The 1D preset leaves a half-bar on the left and 2.5 bars on the right.
  const x = Math.round((await plot.boundingBox()).width * (data.length - 0.5) / (data.length + 3));
  await plot.hover({ position: { x, y: 100 } });
  const tip = page.locator('.crosshair-tooltip');
  await expect(tip.locator('.crosshair-tooltip-grid')).toContainText('O$179.00H$181.00L$169.50C$170.00');
  await expect(tip.locator('.crosshair-tooltip-row').first()).toContainText('905');
  await expect(tip).toContainText('RSI59');
  // A visibility poll starts with the 905-share candle. The next second
  // arrives before the response. Its volume must survive the correction.
  const requested = page.waitForRequest('**/market-data/bars/CBRS?*');
  await page.evaluate(() => document.dispatchEvent(new Event('visibilitychange')));
  await requested;
  const response = page.waitForResponse('**/market-data/bars/CBRS?*');
  send(now + 1000);
  await plot.hover({ position: { x, y: 110 } });
  await expect(tip.locator('.crosshair-tooltip-row').first()).toContainText('910');
  release();
  await response;
  await values.getByTitle('Hide MA50').click();
  await verify();
  await plot.hover({ position: { x, y: 100 } });
  // Only REST supplied this low. The two ticks alone would also total 910.
  await expect(tip.locator('.crosshair-tooltip-grid')).toContainText('L$168.00');
  await expect(tip.locator('.crosshair-tooltip-row').first()).toContainText('910');
  send(now + 30000);
  // Both of the final two candles closed at 170, including the live
  // correction to the previous minute. The overlapping backfill is stale.
  await expect(values).toContainText('MA20: 170.45');
});

test('RSI is off until asked for; MA and RSI hide independently and keep their periods', async ({ page }) => {
  // What the chart wrote just by opening while RSI was on by default.
  await page.addInitScript(() => {
    localStorage.setItem('market-chart:showRsi', 'true');
    localStorage.setItem('market-chart:rsiPeriod', '14');
  });
  await mockAPI(page, { 'GET /market-data/daily/stocks/AAPL': { data: bars } });
  await page.setViewportSize({ width: 2200, height: 1000 });
  await page.goto('/market?symbol=AAPL');

  const values = page.locator('.chart-indicators');
  const pricePane = page.locator('.chart-wrapper .tv-lightweight-charts tr').first();
  const height = () => pricePane.evaluate((row) => row.clientHeight);
  const button = (name) => page.getByRole('button', { name, exact: true });
  await expect(values).toHaveText('MA20: 170.50MA50: 155.50', { timeout: 15000 });
  const fullHeight = await height();
  expect(await storedPref(page, 'rsi')).toBeNull();
  // The data can arrive while the chart's reveal animation still hides the buttons.
  const ma20 = values.getByTitle('Hide MA20');
  await expect(ma20).toBeVisible();
  await ma20.press('Enter');
  await expect(values.getByTitle('Hide MA50')).toBeFocused();
  await page.locator('.toolbar-item--indicators > button').click();
  await button('RSI').click();
  await expect(values).toContainText('RSI (14): 100');
  await expect.poll(height).toBeLessThan(fullHeight);
  await button('RSI (7)').click();
  await button('Moving averages').click();
  await expect(values).toHaveText('RSI (7): 100');
  await button('RSI').click();
  await expect(values).toHaveCount(0);
  await expect.poll(height).toBe(fullHeight);
  await expect.poll(() => storedPref(page, 'rsi')).toBe('{"period":7,"shown":false}');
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
  const loading = page.getByRole('status', { name: 'Loading earlier prices…' });
  await expect(loading).toBeVisible();
  await expect(page.locator('.chart-wrapper .shimmer-sweep')).toHaveText('Loading earlier prices…');
  await page.locator('.toolbar-item--indicators > button').click();
  await page.getByRole('button', { name: 'MA200', exact: true }).click();
  await expect(values).toContainText('MA200: —');
  expect(requests).toBe(2);
  release();
  await expect(values).toContainText('MA200: 116.80');
  await expect(loading).toBeHidden();
});

test("a message carries what the user's chart draws", async ({ page }) => {
  await page.addInitScript(() => {
    localStorage.setItem('market-chart:maPeriods', '[100]');
    localStorage.setItem('market-chart:priceStyle', '{"candle":"hollow","volumeOverlays":["session"]}');
    localStorage.setItem('market-chart:priceScaleMode', '1');
  });
  await mockAPI(page, { 'GET /market-data/daily/stocks/AAPL': { data: bars } });
  await page.setViewportSize({ width: 2200, height: 1000 });
  await page.goto('/market?symbol=AAPL');
  await expect(page.locator('.chart-indicators')).toContainText('MA100', { timeout: 15000 });
  await page.locator('.toolbar-item--indicators > button').click();
  await page.getByRole('button', { name: 'RSI (7)', exact: true }).click();
  await page.route('**/threads/**/messages', route => route.fulfill({ status: 200, contentType: 'text/event-stream', body: '' }));
  const composer = page.getByRole('textbox', { name: 'Message to the agent' });
  await composer.fill('What do you see?');
  const sent = page.waitForRequest(r => r.method() === 'POST' && r.url().endsWith('/messages'));
  await composer.press('Enter');
  expect((await sent).postDataJSON().chart_views[0].settings).toEqual({
    ma: [100], rsi: 7, candle: 'hollow', volume: ['session'], scale: 'log',
  });
});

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
  await showRsi(page);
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
    await showRsi(page);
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
