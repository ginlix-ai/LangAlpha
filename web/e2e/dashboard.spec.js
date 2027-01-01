/**
 * E2E tests for the Dashboard page.
 * Covers market indices, news feed, watchlist/portfolio CRUD, and onboarding.
 */
import {
  test,
  expect,
  mockAPI,
  resetMockServer,
  configureSSE,
} from './fixtures.js';
import {
  defaultResponses,
  sampleIndexSnapshot,
  sampleNewsArticle,
  sampleWatchlistItem,
  samplePortfolioHolding,
} from './helpers/mockResponses.js';

// Shared index snapshot data used across multiple tests
const allIndexSnapshots = [
  sampleIndexSnapshot('GSPC', 5500.25, 25.5),
  sampleIndexSnapshot('IXIC', 17200.5, -50.0),
  sampleIndexSnapshot('DJI', 39800.0, 120.0),
  sampleIndexSnapshot('RUT', 2050.75, 10.25),
  sampleIndexSnapshot('VIX', 15.3, -0.5),
];

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/** Suppress the onboarding dialog via localStorage before page load. */
async function suppressOnboarding(page) {
  await page.addInitScript(() => {
    localStorage.setItem(
      'langalpha-onboarding-ignored-at',
      String(Date.now()),
    );
  });
}

/** Additional routes beyond defaultResponses that the dashboard needs. */
function dashboardOverrides(extra = {}) {
  return {
    // market-status is fetched by the dashboard (via marketUtils.fetchMarketStatus)
    'GET /market-data/market-status': {
      market: 'open',
      afterHours: false,
      earlyHours: false,
      serverTime: new Date().toISOString(),
    },
    // stock search is used by AddWatchlistItemDialog / AddPortfolioHoldingDialog
    'GET /market-data/search/stocks': (route) => {
      const url = new URL(route.request().url());
      const q = (url.searchParams.get('query') || '').toUpperCase();
      const results =
        q.length > 0
          ? [
              {
                symbol: 'AAPL',
                name: 'Apple Inc.',
                exchangeShortName: 'NASDAQ',
                currency: 'USD',
              },
            ]
          : [];
      return route.fulfill({
        status: 200,
        contentType: 'application/json',
        body: JSON.stringify({ query: q, results, count: results.length }),
      });
    },
    // stock names endpoint (POST)
    'POST /market-data/stocks/names': { names: {} },
    ...extra,
  };
}

/**
 * Configure the mock SSE server for intraday index endpoints.
 * The app calls GET /api/v1/market-data/intraday/indexes/:symbol for each
 * index. These go to the mock server directly (not intercepted by page.route).
 */
async function configureIntradayDefaults() {
  const symbols = ['GSPC', 'IXIC', 'DJI', 'RUT', 'VIX'];
  for (const sym of symbols) {
    await configureSSE({
      method: 'GET',
      path: `/api/v1/market-data/intraday/indexes/${sym}`,
      json: { data: [] },
    });
  }
}

/** The dashboard widget of the given registry type (`data-widget-type` on its frame). */
function widget(page, type) {
  return page.locator(`[data-widget-type="${type}"]`);
}

/** The watchlist/holdings widget from the default layout. */
function holdingsWidget(page) {
  return widget(page, 'personal.portfolioWatchlist');
}

/**
 * Preferences that keep what is saved, for `GET` and `PUT` alike. The tab a
 * reader picks in the holdings widget is saved a moment later: with no answer
 * for the save the widget goes back to its old tab, and takes a row's open
 * menu with it.
 */
function savedPreferences() {
  let prefs = defaultResponses['GET /users/me/preferences'];
  return (route) => {
    if (route.request().method() === 'PUT') {
      const patch = route.request().postDataJSON();
      prefs = { ...prefs, ...patch, other_preference: { ...prefs.other_preference, ...patch.other_preference } };
    }
    return route.fulfill({ json: prefs });
  };
}

/**
 * Waits for the grid to stop moving. Each cell fits its content, so a widget
 * whose data lands after first paint resizes its cell and the cells below it
 * slide to their new places. A click is a press and a release: a row that
 * slides out from under the pointer between the two takes the release to the
 * page behind it, the click goes to an ancestor of both, and Playwright, which
 * checks only the press, reports the click done while nothing opened.
 *
 * Settled is every placeholder gone (a skeleton bar, or a cell holding its
 * height for one with `data-fit-hold`), so every widget's data is in, and then
 * no cell moving across a window longer than the shrink debounce in
 * WidgetFrame, after which a cell reports a smaller height and starts to slide.
 */
async function gridSettled(page) {
  await expect(page.locator('[data-widget-type]').locator('[data-fit-hold], .animate-pulse')).toHaveCount(0);
  await expect.poll(() => page.evaluate(() => new Promise((resolve) => {
    const cells = () => Array.from(document.querySelectorAll('[data-widget-type]'), (cell) => {
      const r = cell.getBoundingClientRect();
      return `${r.x},${r.y},${r.width},${r.height}`;
    }).join(' ');
    const sliding = () => document.getAnimations().some((a) => a.effect?.target?.classList?.contains('react-grid-item'));
    const start = performance.now();
    const before = cells();
    const frame = () => {
      if (sliding() || cells() !== before) return resolve(false);
      if (performance.now() - start > 300) return resolve(true);
      requestAnimationFrame(frame);
    };
    requestAnimationFrame(frame);
  }))).toBe(true);
}

// ---------------------------------------------------------------------------
// Test setup
// ---------------------------------------------------------------------------

test.beforeEach(async ({ page }) => {
  await resetMockServer();
  await configureIntradayDefaults();
  await suppressOnboarding(page);
});

test('a holdings-only dashboard can delete a watchlist item without fetching indexes or news', async ({ page }) => {
  const requests = [];
  page.on('request', (request) => {
    const { pathname } = new URL(request.url());
    if (/\/(news|market-data\/(snapshots|intraday)\/indexes)(\/|$)/.test(pathname)) requests.push(pathname);
  });
  const prefs = defaultResponses['GET /users/me/preferences'];
  const dashboard = {
    version: 2,
    widgets: [{ id: 'list', type: 'personal.portfolioWatchlist', config: {} }],
    layouts: { lg: [{ i: 'list', x: 0, y: 0, w: 12, h: 14 }] },
  };
  await mockAPI(page, dashboardOverrides({
    'GET /users/me/preferences': { ...prefs, other_preference: { ...prefs.other_preference, dashboard } },
    'GET /users/me/watchlists/*/items': { items: [sampleWatchlistItem({ symbol: 'TSLA', watchlist_item_id: 'wi-del' })], total: 1 },
    'DELETE /users/me/watchlists/*/items/*': route => route.fulfill({ status: 200, json: {} }),
  }));
  await page.goto('/dashboard');
  const row = holdingsWidget(page).getByTitle('TSLA');
  await expect(row).toBeVisible();
  await gridSettled(page);
  await row.click({ button: 'right' });
  const [response] = await Promise.all([
    page.waitForResponse(r => r.request().method() === 'DELETE' && r.url().includes('/watchlists/')),
    page.getByRole('menuitem', { name: 'Delete' }).click(),
  ]);
  expect(new URL(response.url()).pathname).toBe('/api/v1/users/me/watchlists/wl-1/items/wi-del');
  expect(response.ok()).toBe(true);
  expect(requests).toEqual([]);
});

// Hold each response until the preceding widget has rendered. Measure from the
// first frame, including any movement that reverses before the last response.
async function expectSteadyReload(page, symbol) {
  const markets = Promise.withResolvers();
  const brief = Promise.withResolvers();
  const lists = Promise.withResolvers();
  const delay = (gate) => async (route) => {
    await gate.promise;
    await route.fallback();
  };
  await page.route('**/market-data/snapshots/indexes*', delay(markets));
  await page.route('**/insights/today*', delay(brief));
  await page.route('**/users/me/watchlists/*/items*', delay(lists));
  await page.route('**/users/me/portfolio*', delay(lists));
  await page.addInitScript(() => {
    const ranges = {};
    const measure = () => {
      for (const type of ['news.feed', 'calendar.earnings']) {
        const widget = document.querySelector(`[data-widget-type="${type}"]`);
        if (!widget) continue;
        const { top } = widget.getBoundingClientRect();
        const range = ranges[type] ??= { min: top, max: top };
        range.min = Math.min(range.min, top);
        range.max = Math.max(range.max, top);
      }
      requestAnimationFrame(measure);
    };
    window.widgetRanges = ranges;
    requestAnimationFrame(measure);
  });

  try {
    await page.reload();
    await expect(holdingsWidget(page).locator('[data-fit-hold]').first()).toBeVisible();
    markets.resolve();
    await expect(widget(page, 'markets.overview').getByText('5,500.25').first()).toBeVisible();
    brief.resolve();
    await expect(widget(page, 'insight.brief').locator('[data-fit-hold]')).toHaveCount(0);
    lists.resolve();
    await expect(holdingsWidget(page).getByTitle(symbol)).toBeVisible();
    await gridSettled(page);
    const ranges = await page.evaluate(() => window.widgetRanges);
    for (const type of ['news.feed', 'calendar.earnings']) {
      const { min, max } = ranges[type];
      expect(max - min, type).toBeLessThanOrEqual(2);
    }
  } finally {
    markets.resolve();
    brief.resolve();
    lists.resolve();
  }
}

const longWatchlist = ['TSLA', 'NVDA', 'AMD', 'AVGO', 'IBM', 'QCOM', 'INTC', 'MSFT', 'GOOG', 'META', 'AMZN', 'BAC']
  .map((symbol) => sampleWatchlistItem({ symbol, watchlist_item_id: symbol }));

test('the phone calendar holds its latest height when the date changes', async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.clock.setFixedTime(new Date('2026-12-13T12:00:00Z'));
  const data = Array.from({ length: 10 }, (_, i) => ({ symbol: `SYM${i}`, date: '2026-12-15' }));
  await mockAPI(page, dashboardOverrides({ 'GET /calendar/earnings': { data } }));
  await page.goto('/dashboard');
  const calendar = widget(page, 'calendar.earnings');
  await expect(calendar.getByText('SYM0', { exact: true })).toBeVisible();
  await gridSettled(page);
  const height = await calendar.evaluate((el) => el.offsetHeight);

  const nextDay = Promise.withResolvers();
  await page.route('**/calendar/earnings*', async (route) => {
    await nextDay.promise;
    await route.fallback();
  });
  try {
    await page.clock.setFixedTime(new Date('2026-12-14T12:00:00Z'));
    await page.evaluate(() => document.dispatchEvent(new Event('visibilitychange')));
    await expect(calendar.locator('[data-fit-hold]')).toBeVisible();
    await expect(calendar.getByText('SYM0', { exact: true })).toHaveCount(0);
    expect(await calendar.evaluate((el) => el.offsetHeight)).toBe(height);
  } finally {
    nextDay.resolve();
  }
});

for (const width of [390, 1280]) {
  test.describe(`widget loading at ${width}px`, () => {
    test.use({ viewport: { width, height: 844 } });

    test.beforeEach(async ({ page }) => {
      await mockAPI(page, dashboardOverrides({
        'GET /market-data/snapshots/indexes': { snapshots: allIndexSnapshots },
        'GET /users/me/watchlists/*/items': { items: longWatchlist, total: longWatchlist.length },
        'GET /users/me/portfolio': { holdings: [samplePortfolioHolding()] },
      }));
    });

    test('a failed read preserves the previous list height', async ({ page }) => {
      await page.goto('/dashboard');
      await expect(holdingsWidget(page).getByTitle('TSLA')).toBeVisible();
      await gridSettled(page);

      const items = '**/users/me/watchlists/*/items*';
      const fail = (route) => route.fulfill({ status: 500, json: { detail: 'Unavailable' } });
      await page.route(items, fail);
      await page.reload();
      // The widget reports failure only after the membership query retries.
      await expect(holdingsWidget(page).locator('[data-fit-error]')).toBeVisible({ timeout: 15_000 });
      await gridSettled(page);
      await page.unroute(items, fail);
      await expectSteadyReload(page, 'TSLA');
    });

    test('a previously empty list remembers its new height', async ({ page }) => {
      await page.route('**/users/me/watchlists/*/items*', (route) =>
        route.fulfill({ json: { items: [], total: 0 } }), { times: 1 });
      await page.goto('/dashboard');
      await expect(holdingsWidget(page)).toBeVisible();
      await gridSettled(page);
      await expect(holdingsWidget(page).getByTitle('TSLA')).toHaveCount(0);
      await page.reload();
      await expect(holdingsWidget(page).getByTitle('TSLA')).toBeVisible();
      await gridSettled(page);
      await expectSteadyReload(page, 'TSLA');
    });

    test('expanding earlier briefs keeps the collapsed height for the next visit', async ({ page }) => {
      const insights = Array.from({ length: 4 }, (_, i) => ({
        market_insight_id: String(i),
        type: 'market_update',
        headline: `Market update ${i}`,
        summary: 'Technology shares rose in early trading.',
        completed_at: new Date(Date.now() - i * 3600000).toISOString(),
      }));
      await page.route('**/insights/today*', (route) => route.fulfill({ json: { insights } }));
      await page.goto('/dashboard');
      const brief = widget(page, 'insight.brief');
      await expect(brief.getByText('Market update 0', { exact: true })).toBeVisible();
      await gridSettled(page);
      await brief.locator('button[aria-expanded="false"]').click();
      await expect(brief.getByText('Market update 3', { exact: true })).toBeVisible();
      await gridSettled(page);
      await expectSteadyReload(page, 'TSLA');
    });

    test('switching to Holdings remembers the selected tab’s height', async ({ page }) => {
      await page.route('**/users/me/preferences', savedPreferences());
      await page.goto('/dashboard');
      await expect(holdingsWidget(page).getByTitle('TSLA')).toBeVisible();
      await gridSettled(page);
      const saved = page.waitForResponse((r) =>
        r.url().endsWith('/users/me/preferences') && r.request().method() === 'PUT'
        && !!r.request().postDataJSON().other_preference?.dashboard);
      await holdingsWidget(page).getByRole('button', { name: 'Holdings', exact: true }).click();
      await expect(holdingsWidget(page).getByTitle('AAPL')).toBeVisible();
      await saved;
      await gridSettled(page);
      await expectSteadyReload(page, 'AAPL');
    });
  });

  test(`navigation removes dashboard actions while the next section loads at ${width}px`, async ({ page }) => {
    await page.setViewportSize({ width, height: 844 });
    await mockAPI(page, dashboardOverrides());
    let release;
    const held = new Promise((resolve) => { release = resolve; });
    // Hold the lazy page module on the dev server or its production chunk.
    await page.route(/\/MarketView\/MarketView\.tsx(\?|$)|\/assets\/MarketView-[\w-]+\.js$/, async (route) => {
      await held;
      await route.continue();
    });
    try {
      await page.goto('/dashboard');
      const add = page.getByRole('button', { name: 'Add Symbol', exact: true });
      await expect(add).toBeVisible({ timeout: 15000 });
      await page.getByRole('button', { name: 'Market View', exact: true }).click();
      await expect(page.locator('.page-loading--pane')).toBeVisible();
      await expect(add).toHaveCount(0);
    } finally {
      release();
    }
    await expect(page.locator('.page-loading--pane')).toHaveCount(0);
  });
}

// ---------------------------------------------------------------------------
// Market Indices & News
// ---------------------------------------------------------------------------

test.describe('Market Indices & News', () => {
  test('index cards show prices', async ({ page }) => {
    await mockAPI(page, dashboardOverrides({
      'GET /market-data/snapshots/indexes': { snapshots: allIndexSnapshots },
    }));

    await page.goto('/dashboard');

    const markets = widget(page, 'markets.overview');

    // Verify S&P 500 card renders with symbol, name, and price, giving the
    // page's first paint the budget other specs give it. Each index is a card
    // whose title (its symbol) is the card's button, its name beside it.
    await expect(markets.getByRole('button', { name: 'GSPC', exact: true })).toBeVisible({ timeout: 15000 });
    await expect(markets.getByText('S&P 500', { exact: true })).toBeVisible();
    await expect(markets.getByText('5,500.25')).toBeVisible();

    // Verify NASDAQ card
    await expect(markets.getByText('NASDAQ', { exact: true })).toBeVisible();
    await expect(markets.getByText('17,200.50')).toBeVisible();

    // Verify all 5 index cards are present
    await expect(markets.getByText('Dow Jones', { exact: true })).toBeVisible();
    await expect(markets.getByText('Russell 2000', { exact: true })).toBeVisible();
    await expect(markets.getByRole('button', { name: 'VIX', exact: true })).toBeVisible();
  });

  test('news headlines render with tabs', async ({ page }) => {
    const articles = [
      sampleNewsArticle({ id: 'n1', title: 'Tech Stocks Surge' }),
      sampleNewsArticle({ id: 'n2', title: 'Fed Holds Rates Steady' }),
    ];

    await mockAPI(page, dashboardOverrides({
      'GET /news': {
        results: articles,
        count: articles.length,
        next_cursor: null,
      },
    }));

    await page.goto('/dashboard');

    const news = widget(page, 'news.feed');

    // Headlines render in the default (Market) feed, one row a story
    await expect(news.getByTitle('Tech Stocks Surge')).toBeVisible();
    await expect(news.getByTitle('Fed Holds Rates Steady')).toBeVisible();

    // Source tabs are present
    for (const tab of ['Top', 'Market', 'Portfolio', 'Watchlist']) {
      await expect(
        news.getByRole('button', { name: tab, exact: true }),
      ).toBeVisible();
    }

    // Switching to the Portfolio tab with no holdings shows its empty state
    // in place of the market headlines
    const portfolioTab = news.getByRole('button', { name: 'Portfolio', exact: true });
    await portfolioTab.click();
    await expect(portfolioTab).toHaveAttribute('aria-pressed', 'true');
    await expect(
      news.getByText('Add to portfolio to see news'),
    ).toBeVisible();
    await expect(news.getByTitle('Tech Stocks Surge')).toHaveCount(0);
  });

  // Off macOS, Chromium can show white through an option or a select's
  // scrollbar that is see-through. The open list is outside the page, so what
  // it is painted from is checked instead.
  for (const cardStyle of ['balanced', 'terminal', 'soft']) {
    test(`the news source list is readable in dark, ${cardStyle}`, async ({ page }) => {
      await page.addInitScript((style) => {
        localStorage.setItem('theme', 'dark');
        localStorage.setItem('cardStyle.v2', style);
      }, cardStyle);
      await mockAPI(page, dashboardOverrides({
        'GET /news': { results: [sampleNewsArticle()], count: 1, next_cursor: null },
      }));
      await page.goto('/dashboard');

      const source = widget(page, 'news.feed').getByRole('combobox');
      await expect(source).toBeVisible();
      const stamped = await page.evaluate(() => ({ ...document.documentElement.dataset }));
      expect(stamped.theme).toBe('dark');
      // Terminal is the style with no stamp.
      expect(stamped.cardStyle ?? 'terminal').toBe(cardStyle);

      const { menu, option, scrollbar, contrast } = await source.evaluate((el) => {
        const probe = document.body.appendChild(document.createElement('div'));
        probe.style.backgroundColor = 'var(--color-shell-float, var(--color-bg-elevated))';
        const fill = (node, pseudo) => getComputedStyle(node, pseudo).backgroundColor;
        const fills = { menu: fill(probe), option: fill(el.options[1]), scrollbar: fill(el, '::-webkit-scrollbar') };
        probe.remove();
        const luminance = (color) => {
          const [r, g, b] = color.match(/[\d.]+/g).slice(0, 3).map((c) => {
            const v = c / 255;
            return v <= 0.04045 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4;
          });
          return 0.2126 * r + 0.7152 * g + 0.0722 * b;
        };
        const [dark, light] = [fills.option, getComputedStyle(el.options[1]).color].map(luminance).sort((a, b) => a - b);
        return { ...fills, contrast: (light + 0.05) / (dark + 0.05) };
      });
      expect(menu).toMatch(/^rgb\(/);
      expect(contrast).toBeGreaterThanOrEqual(4.5);
      expect({ option, scrollbar }).toEqual({ option: menu, scrollbar: menu });
    });
  }

  test('clicking news opens detail modal', async ({ page }) => {
    const article = sampleNewsArticle({
      id: 'n-detail',
      title: 'Earnings Beat Expectations',
    });

    await mockAPI(page, dashboardOverrides({
      'GET /news': {
        results: [article],
        count: 1,
        next_cursor: null,
      },
      'GET /news/n-detail': {
        id: 'n-detail',
        title: 'Earnings Beat Expectations',
        description: 'Major companies reported strong quarterly results.',
        published_at: '2025-01-15T10:00:00Z',
        source: { name: 'Bloomberg', favicon_url: '' },
        image_url: '',
        tickers: ['AAPL'],
        keywords: ['earnings', 'stocks'],
      },
    }));

    await page.goto('/dashboard');

    // Click the headline once it stays put: the widgets above it are still
    // loading and resizing their cells when it first shows.
    const headline = widget(page, 'news.feed').getByTitle('Earnings Beat Expectations');
    await expect(headline).toBeVisible({ timeout: 15000 });
    await gridSettled(page);
    await headline.click();

    // Modal opens with article content
    await expect(
      page.locator('text=Major companies reported strong quarterly results.'),
    ).toBeVisible();

    // Close via Escape
    await page.keyboard.press('Escape');
    await expect(
      page.locator('text=Major companies reported strong quarterly results.'),
    ).not.toBeVisible();
  });

  test('index card navigates to market view', async ({ page }) => {
    await mockAPI(page, dashboardOverrides({
      'GET /market-data/snapshots/indexes': { snapshots: allIndexSnapshots },
    }));

    await page.goto('/dashboard');

    // Wait for the S&P 500 card to appear
    const spx = widget(page, 'markets.overview').getByText('S&P 500', { exact: true });
    await expect(spx).toBeVisible();

    // Click the S&P 500 card: the whole card answers, not only its title
    await spx.click();

    // Should navigate to /market?symbol=^GSPC
    await page.waitForURL('**/market?symbol=*GSPC*');
    expect(page.url()).toContain('/market');
    expect(page.url()).toContain('GSPC');
  });
});

// ---------------------------------------------------------------------------
// Watchlist CRUD
// ---------------------------------------------------------------------------

test.describe('Watchlist CRUD', () => {
  test('watchlist items render', async ({ page }) => {
    const item = sampleWatchlistItem();

    await mockAPI(page, dashboardOverrides({
      'GET /users/me/watchlists/*/items': {
        items: [item],
        total: 1,
      },
      'GET /market-data/snapshots/stocks': {
        snapshots: [
          {
            symbol: 'TSLA',
            price: 250.0,
            change: 5.0,
            change_percent: 2.04,
            previous_close: 245.0,
          },
        ],
      },
    }));

    await page.goto('/dashboard');

    const holdings = holdingsWidget(page);

    // The widget opens on its Watch tab by default
    await expect(holdings.getByText('Watchlist', { exact: true })).toBeVisible();

    // Symbol renders with its quote
    await expect(holdings.getByTitle('TSLA')).toBeVisible();
    await expect(holdings.getByText('+2.04%')).toBeVisible();
  });

  test('add watchlist item', async ({ page }) => {
    await mockAPI(page, dashboardOverrides({
      'POST /users/me/watchlists/*/items': {
        watchlist_item_id: 'wi-new',
        symbol: 'AAPL',
        name: 'Apple Inc.',
      },
      'GET /users/me/watchlists/*/items': {
        items: [],
        total: 0,
      },
      'GET /market-data/snapshots/stocks': {
        snapshots: [
          {
            symbol: 'AAPL',
            price: 180.0,
            change: 2.0,
            change_percent: 1.12,
            previous_close: 178.0,
          },
        ],
      },
    }));

    await page.goto('/dashboard');

    // Click "Add Symbol" button
    await page.getByRole('button', { name: 'Add Symbol' }).click();

    // Dialog opens with title
    const dialog = page.locator('[role="dialog"]');
    await expect(
      dialog.locator('text=Add Watchlist Item').first(),
    ).toBeVisible();

    // Type search query (scoped to dialog to avoid matching the dashboard search)
    await dialog
      .getByPlaceholder('Search by symbol or company name...')
      .fill('AAPL');

    // Wait for search results
    await expect(page.locator('text=Apple Inc.').first()).toBeVisible();

    // Select the stock
    await page
      .locator('button', { hasText: 'Apple Inc.' })
      .first()
      .click();

    await expect(dialog.getByText('$180.00')).toBeVisible();
    await dialog.getByLabel('Notes').fill('Earnings');
    await dialog.getByLabel('Above').fill('200');
    await dialog.getByLabel('Below').fill('150');

    // Narrowed to a phone and back, the dialog keeps the layout it opened in and the draft.
    const desktop = page.viewportSize();
    await page.setViewportSize({ width: 390, height: 844 });
    await expect(dialog.getByLabel('Notes')).toHaveValue('Earnings');
    await expect(dialog).not.toHaveAttribute('data-sheet', '');
    await page.setViewportSize(desktop);
    await expect(dialog.getByLabel('Notes')).toHaveValue('Earnings');

    const [response] = await Promise.all([
      page.waitForResponse((r) => r.url().includes('/watchlists/') && r.request().method() === 'POST'),
      dialog.getByRole('button', { name: 'Add to Watchlist' }).click(),
    ]);

    expect(new URL(response.url()).pathname).toBe('/api/v1/users/me/watchlists/wl-1/items');
    expect(response.request().postDataJSON()).toMatchObject({
      symbol: 'AAPL',
      notes: 'Earnings',
      alert_settings: { price_above: 200, price_below: 150 },
    });
    await expect(dialog).toBeHidden();
  });
});

// ---------------------------------------------------------------------------
// Suggestion chips (regression coverage for the dashboard chat input)
// ---------------------------------------------------------------------------

test.describe('Dashboard chat suggestion chips', () => {
  test('chips: a11y-gated by focus, click fills input, blur unmounts', async ({ page }) => {
    await mockAPI(page, dashboardOverrides({}));
    await page.goto('/dashboard');

    const bubbles = page.getByTestId('dashboard-suggestion-bubble');
    const textarea = page.getByTestId('dashboard-chat-input').locator('textarea');
    // Role-based check pins the a11y invariant (chips not in tab order / a11y tree
    // when unfocused), so a future inert/aria-hidden refactor would still satisfy it
    // even if DOM mounting changed.
    const tslaChip = page.getByRole('button', { name: 'Compare TSLA vs BYD' });

    // Unfocused: chips absent from DOM AND a11y tree.
    await expect(bubbles).toHaveCount(0);
    await expect(tslaChip).toHaveCount(0);

    // Focus mounts chips in DOM and a11y tree.
    await textarea.focus();
    await expect(bubbles).toHaveCount(4);
    await expect(tslaChip).toHaveCount(1);

    // Click chip -> textarea value updates. Chip's onMouseDown preventDefault
    // keeps focus on the textarea, so chips remain mounted.
    await tslaChip.click();
    await expect(textarea).toHaveValue('Compare TSLA vs BYD');

    // setValue queues setTimeout(focus, 0) to refocus the textarea. Drain the
    // macrotask queue before blurring, otherwise the queued refocus fires AFTER
    // our blur and remounts the chips.
    await page.evaluate(() => new Promise((r) => setTimeout(r, 0)));

    // Blur -> chips unmount from both DOM and a11y tree.
    await textarea.blur();
    await expect(bubbles).toHaveCount(0);
    await expect(tslaChip).toHaveCount(0);
  });
});

// ---------------------------------------------------------------------------
// Portfolio CRUD
// ---------------------------------------------------------------------------

test.describe('Portfolio CRUD', () => {
  /** Switch to the Holdings tab and set up portfolio with a sample holding. */
  function portfolioOverrides(holdingOverrides = {}, extraOverrides = {}) {
    const holding = samplePortfolioHolding(holdingOverrides);
    const preferences = savedPreferences();
    return dashboardOverrides({
      'GET /users/me/preferences': preferences,
      'PUT /users/me/preferences': preferences,
      'GET /users/me/portfolio': { holdings: [holding] },
      'GET /market-data/snapshots/stocks': {
        snapshots: [
          {
            symbol: holding.symbol,
            price: 180.0,
            change: 2.0,
            change_percent: 1.12,
            previous_close: 178.0,
          },
        ],
      },
      ...extraOverrides,
    });
  }

  test('portfolio holdings render', async ({ page }) => {
    await mockAPI(page, portfolioOverrides());

    await page.goto('/dashboard');

    const holdings = holdingsWidget(page);

    // Switch from the default Watch tab to Holdings
    await holdings.getByRole('button', { name: 'Holdings', exact: true }).click();
    await expect(
      holdings.getByRole('button', { name: 'Add Transaction' }),
    ).toBeVisible();

    // Symbol and share count visible
    await expect(holdings.getByTitle('AAPL')).toBeVisible();
    await expect(holdings.getByText('10 shares')).toBeVisible();

    // Market value ($1,800.00 = 10 shares * $180.00), in the row and the NAV
    await expect(holdings.getByText('$1,800.00').first()).toBeVisible();
  });

  test('add portfolio holding', async ({ page }) => {
    let addCaptured = null;

    await mockAPI(page, dashboardOverrides({
      'GET /users/me/portfolio': { holdings: [] },
      'POST /users/me/portfolio': (route) => {
        addCaptured = route.request().postDataJSON();
        return route.fulfill({
          status: 200,
          contentType: 'application/json',
          body: JSON.stringify({
            user_portfolio_id: 'ph-new',
            symbol: addCaptured?.symbol || 'AAPL',
            quantity: addCaptured?.quantity || '10',
            average_cost: addCaptured?.average_cost || '150.00',
          }),
        });
      },
    }));

    await page.goto('/dashboard');

    // Switch to Holdings tab
    await page.getByRole('button', { name: 'Holdings' }).click();

    // Click "Add Transaction"
    await page.getByRole('button', { name: 'Add Transaction' }).click();

    // Dialog opens
    const dialog = page.locator('[role="dialog"]');
    await expect(
      dialog.locator('text=Add Portfolio Holding').first(),
    ).toBeVisible();

    // Search for stock (scoped to dialog to avoid matching the dashboard search)
    await dialog
      .getByPlaceholder('Search by symbol or company name...')
      .fill('AAPL');
    await expect(dialog.locator('text=Apple Inc.').first()).toBeVisible();

    // Select stock
    await page
      .locator('button', { hasText: 'Apple Inc.' })
      .first()
      .click();

    // Fill in quantity and average cost
    await page.locator('input[placeholder="e.g. 10.5"]').fill('25');
    await page.locator('input[placeholder="e.g. 175.50"]').fill('150');

    // Click "Add to Portfolio" and wait for the POST to complete
    await Promise.all([
      page.waitForResponse((r) => r.url().includes('/portfolio') && r.request().method() === 'POST'),
      page.getByRole('button', { name: 'Add to Portfolio' }).click(),
    ]);

    // Verify the POST payload
    expect(addCaptured).toBeTruthy();
    expect(addCaptured.symbol).toBe('AAPL');
    expect(addCaptured.quantity).toBe(25);
    expect(addCaptured.average_cost).toBe(150);
  });

  test('edit portfolio holding', async ({ page }) => {
    let updateCaptured = null;

    await mockAPI(page, portfolioOverrides({}, {
      'PUT /users/me/portfolio/*': (route) => {
        updateCaptured = route.request().postDataJSON();
        return route.fulfill({
          status: 200,
          contentType: 'application/json',
          body: JSON.stringify({
            user_portfolio_id: 'ph-1',
            symbol: 'AAPL',
            quantity: updateCaptured?.quantity,
            average_cost: updateCaptured?.average_cost,
          }),
        });
      },
    }));

    await page.goto('/dashboard');

    // Switch to Holdings tab
    const holdings = holdingsWidget(page);
    await holdings.getByRole('button', { name: 'Holdings', exact: true }).click();
    const row = holdings.getByTitle('AAPL');
    await expect(row).toBeVisible();

    // Right-click to open the row's context menu (Radix ContextMenu)
    await row.click({ button: 'right' });

    // Click "Edit" in context menu (Radix renders items as role="menuitem")
    await page.getByRole('menuitem', { name: 'Edit' }).click();

    // Edit dialog opens with the holding's values pre-filled
    const editDialog = page.getByRole('dialog', { name: /Edit holding/ });
    await expect(editDialog).toBeVisible();

    // The edit dialog has two number inputs: Quantity and Average Cost
    const editDialogInputs = editDialog.getByRole('spinbutton');
    await expect(editDialogInputs.nth(0)).toHaveValue('10');
    await expect(editDialogInputs.nth(1)).toHaveValue('150');
    await editDialogInputs.nth(0).fill('20');
    await editDialogInputs.nth(1).fill('155');

    // Click Save and wait for the PUT to complete
    await Promise.all([
      page.waitForResponse((r) => r.url().includes('/portfolio/') && r.request().method() === 'PUT'),
      editDialog.getByRole('button', { name: 'Save' }).click(),
    ]);

    // Verify PUT was called with new values
    expect(updateCaptured).toBeTruthy();
    expect(updateCaptured.quantity).toBe(20);
    expect(updateCaptured.average_cost).toBe(155);
  });

  test('delete portfolio holding with confirm', async ({ page }) => {
    let deleteCalled = false;

    await mockAPI(page, portfolioOverrides({}, {
      'DELETE /users/me/portfolio/*': (route) => {
        deleteCalled = true;
        return route.fulfill({ status: 200, body: '{}' });
      },
    }));

    await page.goto('/dashboard');

    // Switch to Holdings tab
    const holdings = holdingsWidget(page);
    await holdings.getByRole('button', { name: 'Holdings', exact: true }).click();
    const row = holdings.getByTitle('AAPL');
    await expect(row).toBeVisible();

    // Right-click to open the row's context menu (Radix ContextMenu)
    await row.click({ button: 'right' });

    // Click "Delete" in context menu (Radix renders items as role="menuitem")
    await page.getByRole('menuitem', { name: 'Delete' }).click();

    // Confirm dialog appears
    await expect(
      page.locator('text=Remove this holding from your portfolio?'),
    ).toBeVisible();

    // Click the confirm "Delete" button in the ConfirmDialog and wait for the DELETE to complete
    // The ConfirmDialog has two buttons: Cancel and the confirm label (Delete)
    const confirmDialog = page.locator('[role="dialog"]', {
      hasText: 'Remove this holding',
    });
    await Promise.all([
      page.waitForResponse((r) => r.url().includes('/portfolio/') && r.request().method() === 'DELETE'),
      confirmDialog.getByRole('button', { name: 'Delete' }).click(),
    ]);

    // Verify the DELETE request was sent
    expect(deleteCalled).toBe(true);
  });
});

// ---------------------------------------------------------------------------
// Onboarding
// ---------------------------------------------------------------------------

test.describe('Personalization', () => {
  test('the welcome banner appears until an investing profile is saved', async ({ page }) => {
    // Do NOT suppress personalization for this test -- override beforeEach
    await page.addInitScript(() => {
      localStorage.removeItem('langalpha-onboarding-ignored-at');
      localStorage.removeItem('langalpha-personalization-snoozed-at');
    });

    await mockAPI(page, dashboardOverrides({
      'GET /users/me': {
        user_id: 'local-dev-user',
        name: 'Test User',
        email: 'test@test.com',
        onboarding_completed: false,
        has_api_key: true,
        has_oauth_token: false,
      },
    }));

    await page.goto('/dashboard');

    // The banner offering the welcome flow should appear
    const banner = page.getByTestId('welcome-banner');
    await expect(banner.getByText('Set up your investing profile')).toBeVisible();
    await expect(banner.getByRole('button', { name: 'Set up' })).toBeVisible();

    // Dismiss button present (X icon with aria-label)
    const dismissBtn = banner.getByRole('button', { name: 'Close' });
    await expect(dismissBtn).toBeVisible();

    // Click dismiss to close the banner
    await dismissBtn.click();

    // Banner should disappear
    await expect(banner).not.toBeVisible();
  });
});
