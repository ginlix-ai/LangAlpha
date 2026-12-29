import { PANEL_CAPTURE_MS } from '../src/packs/finance/marketLayouts/panelTiming';
import { test, expect, mockAPI } from './fixtures.js';
import { WORKSPACE, switchTheme, bars, sendLayoutQuestion } from './market-view-helpers.js';

function watchLayoutPng(mode) {
  const shown = document.querySelector('.market-chart-container');
  const encode = HTMLCanvasElement.prototype.toDataURL;
  window.failures = 0;
  HTMLCanvasElement.prototype.toDataURL = function (...args) {
    const png = encode.apply(this, args);
    if (args[0] === 'image/png' && Math.abs(this.width - shown.offsetWidth) <= 1 && Math.abs(this.height - shown.offsetHeight) <= 1) {
      if (mode === 'fail') {
        window.failures++;
        throw new Error('No picture');
      }
      HTMLCanvasElement.prototype.toDataURL = encode;
      window.replacementPng = png;
    }
    return png;
  };
}

/** Keeps the panel's picture back, and the capture with it, until `releasePanel`. */
function holdCapture(page, id = 'monthly-returns') {
  return page.evaluate(({ timeout, id }) => {
    window.releasePanel = null;
    // Keep the fallback from committing a partial PNG before we release the reply.
    const schedule = window.setTimeout;
    window.setTimeout = (fn, ms, ...args) => schedule(fn, ms === timeout ? 60000 : ms, ...args);
    const panel = document.querySelector('[data-panel="' + id + '"]');
    window.addEventListener('message', function hold(event) {
      if (event.source !== panel.contentWindow || !event.data?.png) return;
      window.removeEventListener('message', hold, true);
      event.stopImmediatePropagation();
      window.releasePanel = () => window.dispatchEvent(new MessageEvent('message', event));
    }, true);
  }, { timeout: PANEL_CAPTURE_MS, id });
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
  await holdCapture(page);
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
  await holdCapture(page);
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

  await page.evaluate(watchLayoutPng, 'fail');
  await capture.click();
  await expect(page.getByText("Couldn't add the image").first()).toBeVisible({ timeout: 10000 });
  expect(await page.evaluate(() => window.failures)).toBe(1);
  expect(await image.getAttribute('src')).toBe(original);
  const quick = page.locator('.market-quick-query-card').first();
  const question = await quick.innerText();
  await quick.click();
  await expect(image).toHaveCount(0);
  const composer = page.getByRole('textbox', { name: 'Message to the agent' });
  await expect(composer).toHaveValue(question);
  await expect.poll(() => page.evaluate(() => window.failures), { timeout: 10000 }).toBe(2);
  await expect(page.getByRole('button', { name: 'Send message', exact: true })).toBeEnabled({ timeout: 10000 });
  await page.route('**/threads/**/messages', route => route.fulfill({ status: 200, contentType: 'text/event-stream', body: '' }));
  const sent = page.waitForRequest(r => r.method() === 'POST' && r.url().endsWith('/messages'));
  await composer.press('Enter');
  expect((await sent).postDataJSON().additional_context.filter(c => c.type === 'image')).toEqual([]);
});

test('moving on while the picture is made neither fails it nor changes what it says', async ({ page }) => {
  await mockAPI(page, {
    'GET /workspaces': { workspaces: [WORKSPACE], total: 1, limit: 50, offset: 0 },
    'GET /market-data/daily/stocks/AAPL': { data: bars },
  });
  await page.setViewportSize({ width: 1800, height: 1090 });
  await page.goto('/market?symbol=AAPL&layout=big-moves&ws=ws-mine');
  const rows = page.frameLocator('[data-panel="big-moves"]').getByRole('button');
  await rows.first().waitFor();
  const pane = page.locator('.layout-pane').first();
  const plot = await pane.boundingBox();
  const reading = pane.locator('header');
  const latest = await reading.innerText();

  await holdCapture(page, 'big-moves');
  await page.getByRole('button', { name: 'Capture chart' }).click();
  await page.waitForFunction(() => !!window.releasePanel);
  await page.mouse.move(plot.x + plot.width * 0.3, plot.y + plot.height * 0.5);
  await expect.poll(() => reading.innerText()).not.toBe(latest);
  await rows.first().click();
  await expect(rows.first()).toHaveAttribute('aria-pressed', 'true');
  await page.evaluate(() => window.releasePanel());
  const image = page.locator('img[alt="Chart"]');
  await expect(image).toBeVisible();

  // The thumbnail opens the picture that goes out.
  await page.getByRole('button', { name: 'Preview Chart' }).click();
  const preview = page.getByRole('dialog').getByRole('img');
  await expect(preview).toBeVisible();
  const src = await preview.getAttribute('src');
  await page.keyboard.press('Escape');
  await expect(page.getByRole('dialog')).toHaveCount(0);

  await page.route('**/threads/**/messages', route => route.fulfill({ status: 200, contentType: 'text/event-stream', body: '' }));
  const sent = page.waitForRequest(r => r.method() === 'POST' && r.url().endsWith('/messages'));
  await page.getByRole('textbox', { name: 'Message to the agent' }).fill('What is this?');
  await page.keyboard.press('Enter');
  const attached = (await sent).postDataJSON().additional_context.find(c => c.type === 'image');
  expect(attached.data).toBe(src);
  const context = JSON.parse(attached.description.split('\n').find(line => line.startsWith('{')));
  expect(context.panes[0].asOf).toBe(new Date(bars.at(-1).time).toISOString().slice(0, 10));
  expect(context.selectedPeriod).toBeUndefined();
  expect(attached.description).not.toContain('Selected in');
});

function panelPixels(page, png, ids) {
  return page.evaluate(async ({ png, ids }) => {
    const image = new Image();
    image.src = png;
    await image.decode();
    const root = document.querySelector('.market-chart-container').getBoundingClientRect();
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
    { type: 'skills', name: 'chart-layout', instruction: expect.stringContaining('Visible data: ') },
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

test('a panel scrolled part way out of view stays under the bars around it in the picture', async ({ page }) => {
  await mockAPI(page, {
    'GET /workspaces': { workspaces: [WORKSPACE], total: 1, limit: 50, offset: 0 },
    'GET /market-data/daily/stocks/AAPL': { data: bars },
  });
  await page.setViewportSize({ width: 1100, height: 620 });
  await page.goto('/market?symbol=AAPL&layout=pattern-explorer&ws=ws-mine');
  await page.frameLocator('[data-panel="monthly-returns"]').getByRole('button').first().waitFor();
  // A mark over the toolbar, right above a panel that runs on beneath it.
  const spot = await page.evaluate(() => {
    const shown = document.querySelector('.market-chart-container');
    const scroller = document.querySelector('.history-split');
    scroller.scrollTop = scroller.scrollHeight;
    const edge = scroller.getBoundingClientRect().top;
    const panel = Array.from(document.querySelectorAll('.market-panel-frame'), (el) => el.getBoundingClientRect())
      .find((rect) => rect.top < edge - 14 && rect.bottom > edge);
    if (!panel) return null;
    const box = shown.getBoundingClientRect();
    const at = { x: panel.left + 30 - box.left, y: edge - 12 - box.top };
    const mark = document.createElement('div');
    mark.style.cssText = `position:absolute;left:${at.x}px;top:${at.y}px;width:10px;height:10px;z-index:99;background:rgb(255,0,255)`;
    shown.appendChild(mark);
    return { ...at, width: box.width };
  });
  expect(spot).not.toBeNull();
  await page.getByRole('button', { name: 'Capture chart' }).click();
  const src = await page.locator('img[alt="Chart"]').getAttribute('src');
  const pixel = await page.evaluate(async ({ src, spot }) => {
    const image = new Image();
    image.src = src;
    await image.decode();
    const canvas = Object.assign(document.createElement('canvas'), { width: image.width, height: image.height });
    const ctx = canvas.getContext('2d');
    ctx.drawImage(image, 0, 0);
    const scale = image.width / spot.width;
    return [...ctx.getImageData((spot.x + 5) * scale, (spot.y + 5) * scale, 1, 1).data];
  }, { src, spot });
  expect(pixel).toEqual([255, 0, 255, 255]);
});
