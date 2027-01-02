// @vitest-environment node
import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { resolve } from 'node:path';
import { afterEach, describe, expect, it, vi } from 'vitest';

// The dashboard kit is plain script an app loads from its own folder, so there
// is no module to import: it runs here in a jsdom page framed by a stand-in
// for the app. On web's Vitest (`make test-kit`), as the page bridge's suite is.
const ROOT = resolve(import.meta.dirname, '../../..');
const KIT = readFileSync(resolve(ROOT, 'plugins/langalpha_deliverables/skills/dashboard-page/references/kit.js'), 'utf8')
  // Inlined below, where its header's own example tag would end the script.
  .replaceAll('</script', '<\\/script');
const { JSDOM } = createRequire(resolve(ROOT, 'web/package.json'))('jsdom');

const LIVE = { state: 'live', label: 'Realtime', tone: 'live', asOf: null, source: null };
const STALE = { state: 'stale', label: 'Stale', tone: 'warning', asOf: null, source: null };
const quote = (symbol, price, staleSince = null) => ({
  symbol, price, name: symbol, change: 1, changePercent: 1, currency: 'USD', freshness: staleSince ? STALE : LIVE, staleSince,
});
/** The same row as an app from before `staleSince` sends it. */
const older = ({ staleSince: _, ...row }) => ({ ...row, freshness: LIVE });
const minutesAgo = (n) => new Date(Date.now() - n * 60_000).toISOString();
const priced = (price) => expect.stringContaining(`$${price}.00`);

const open = [];
afterEach(() => open.splice(0).forEach((w) => w.close()));

/**
 * A page of these elements in an app holding these quotes. `shows` waits until
 * an element is drawn so, since the kit answers and paints on timers of its
 * own; `tick` sends it quotes.
 */
function page(body, quotes, map = (row) => row) {
  const app = { postMessage: (message) => setTimeout(() => answer(message)) };
  let stream = null;
  const { window: w } = new JSDOM(`<!doctype html><html><head><script>${KIT}</script></head><body>${body}</body></html>`, {
    url: 'https://page.example.com/index.html',
    runScripts: 'dangerously',
    pretendToBeVisual: true,
    beforeParse: (win) => Object.defineProperty(win, 'parent', { value: app, configurable: true }),
  });
  open.push(w);
  const send = (data) => {
    const event = new w.Event('message');
    Object.defineProperties(event, { source: { value: app }, origin: { value: 'https://app.example.com' }, data: { value: { la: 1, ...data } } });
    w.dispatchEvent(event);
  };
  const answer = (m) => {
    if (m.type === 'hello') send({ type: 'welcome', scopes: m.scopes, pending: [], locale: 'en-US' });
    const data = {
      'quotes.stream': quotes.map(map),
      'watchlists.list': [{ id: 'wl', name: 'Mine', items: quotes.map((q) => ({ symbol: q.symbol, name: q.name })) }],
      'portfolio.holdings': quotes.map((q) => ({ symbol: q.symbol, name: q.name, quantity: 1, averageCost: 1, currency: 'USD' })),
    }[m.method];
    if (m.type === 'sub') stream = m.id;
    if (data) send({ type: 'res', id: m.id, ok: true, data });
  };
  const drawn = (tag) => {
    const root = w.document.querySelector(tag).shadowRoot;
    return {
      text: root.querySelector('.body').textContent,
      dim: root.querySelector('.body').classList.contains('dim'),
      warning: root.querySelector('.stale').textContent,
      old: [...root.querySelectorAll('.old[data-sym]')].map((row) => row.dataset.sym),
      oldTotal: root.querySelectorAll('.tot.old').length,
      dots: root.querySelectorAll('.fdot.tone-warning[role=img]').length,
    };
  };
  return {
    format: w.la.format,
    shows: (tag, want) => vi.waitFor(() => expect(drawn(tag)).toMatchObject(want), { timeout: 4000, interval: 10 }),
    tick: (...rows) => rows.forEach((row) => send({ type: 'evt', id: stream, data: map(row) })),
  };
}

describe('a price that stopped refreshing', () => {
  it('is dimmed with its age on a quote, and cleared when it is confirmed again at the same price', async () => {
    const { shows, tick } = page('<la-quote symbol="AAPL"></la-quote>', [quote('AAPL', 200)]);
    await shows('la-quote', { text: priced(200), dim: false, warning: '' });

    tick(quote('AAPL', 200, minutesAgo(3)));
    await shows('la-quote', { text: priced(200), dim: true, warning: "Couldn't refresh · as of 3m ago · retrying" });

    tick(quote('AAPL', 200));
    await shows('la-quote', { text: priced(200), dim: false, warning: '' });
  });

  it('is marked from the first answer, for a page opened while the feed is down', async () => {
    const { shows } = page('<la-quote symbol="AAPL"></la-quote>', [quote('AAPL', 200, minutesAgo(8))]);
    await shows('la-quote', { text: priced(200), dim: true, warning: "Couldn't refresh · as of 8m ago · retrying" });
  });

  it.each(['la-watchlist', 'la-portfolio'])('is marked alone in %s while the other rows are current', async (tag) => {
    const { shows, tick } = page(`<${tag}></${tag}>`, [quote('AAPL', 200), quote('MSFT', 500), quote('TSLA', 410)]);
    await shows(tag, { text: priced(410), old: [] });

    // A total counts the stale price in, so it is no more current than that is.
    tick(quote('TSLA', 410, minutesAgo(5)));
    await shows(tag, { dim: false, warning: '', old: ['TSLA'], dots: 1, oldTotal: tag === 'la-portfolio' ? 1 : 0 });

    // With none current the list is marked whole, by its oldest, and no row twice.
    tick(quote('AAPL', 200, minutesAgo(3)), quote('MSFT', 500, minutesAgo(3)));
    await shows(tag, { dim: true, warning: "Couldn't refresh · as of 5m ago · retrying", old: [], dots: 0 });

    tick(quote('AAPL', 201));
    await shows(tag, { dim: false, warning: '', old: ['MSFT', 'TSLA'] });
  });

  it('is never made up under an app that does not say', async () => {
    const { shows, tick } = page('<la-quote symbol="AAPL"></la-quote>', [quote('AAPL', 200)], older);
    await shows('la-quote', { text: priced(200) });
    // A new price, so what is checked was drawn from this row.
    tick(quote('AAPL', 201, minutesAgo(5)));
    await shows('la-quote', { text: priced(201), dim: false, warning: '' });
  });
});

it('writes a compact number in the unit it rounds to', () => {
  const { compact } = page('', []).format;
  expect([999, 999_940, 999_999, -999_960_000, 1.5e12].map(compact)).toEqual(['999', '999.9K', '1M', '−1B', '1.5T']);
});

describe("a connector's tool", () => {
  /** The page's own script in an app that answers each call from `answers`, in order. */
  function reader(script, answers) {
    const sent = [];
    const app = { postMessage: (m) => { sent.push(m); setTimeout(() => answer(m)); } };
    const { window: w } = new JSDOM(
      `<!doctype html><html><head><meta name="la-scopes" content="News mcp:Draw/listBoards"><script>${KIT}</script></head><body><script>${script}</script></body></html>`,
      {
        url: 'https://page.example.com/index.html', runScripts: 'dangerously', pretendToBeVisual: true,
        beforeParse: (win) => Object.defineProperty(win, 'parent', { value: app, configurable: true }),
      },
    );
    open.push(w);
    const send = (data) => {
      const event = new w.Event('message');
      Object.defineProperties(event, { source: { value: app }, origin: { value: 'https://app.example.com' }, data: { value: { la: 1, ...data } } });
      w.dispatchEvent(event);
    };
    const answer = (m) => {
      if (m.type === 'hello') send({ type: 'welcome', scopes: [], pending: [], locale: 'en-US' });
      if (m.type === 'req' && answers.length) send({ type: 'res', id: m.id, ...answers.shift() });
    };
    return { w, sent, send };
  }

  it('is declared in its own spelling and read by its own call', async () => {
    const { w, sent } = reader("la.mcp('Draw', 'listBoards', { n: 1 }).then(function (r) { window.got = r; });", [{ ok: true, data: { data: [1], asOf: 'x' } }]);
    await vi.waitFor(() => expect(w.got).toEqual({ data: [1], asOf: 'x' }));
    expect(sent.find((m) => m.type === 'hello').scopes).toEqual(['news', 'mcp:Draw/listBoards']);
    expect(sent.find((m) => m.type === 'req')).toMatchObject({ method: 'mcp.call', params: { server: 'Draw', tool: 'listBoards', arguments: { n: 1 } } });
  });

  it('says how often it asks, which is how old paid data may get', async () => {
    const { sent } = reader("la.mcp('Draw', 'listBoards', {}, function () {}, { every: 7200000 });", [{ ok: true, data: { data: 1, asOf: 'x' } }]);
    await vi.waitFor(() => expect(sent.find((m) => m.type === 'req')).toMatchObject({ params: { every: 7200000 } }));
  });

  it('is read at once when the user allows it, and keeps its last answer through a failure', async () => {
    const { w, send } = reader(
      "window.seen = []; la.mcp('Draw', 'listBoards', {}, function (r, e) { seen.push([r && r.data, e && e.code]); });",
      [{ ok: false, error: { code: 'scope', message: 'no' } }, { ok: true, data: { data: 1, asOf: 'x' } }, { ok: false, error: { code: 'reauth', message: 'no' } }],
    );
    await vi.waitFor(() => expect(w.seen).toEqual([[null, 'scope']]));
    send({ type: 'grant', scopes: ['mcp:Draw/listBoards'] });
    await vi.waitFor(() => expect(w.seen[1]).toEqual([1, null]));
    send({ type: 'locale', locale: 'en-US' }); // every read is made again
    await vi.waitFor(() => expect(w.seen[2]).toEqual([1, 'reauth']));
  });

  it('is read at once when the user allows it before the refusal arrives', async () => {
    const answers = [];
    const { w, sent, send } = reader(
      "window.seen = []; la.mcp('Draw', 'listBoards', {}, function (r, e) { seen.push([r && r.data, e && e.code]); }, { every: 3600000 });",
      answers,
    );
    const asked = () => sent.filter((m) => m.type === 'req');
    await vi.waitFor(() => expect(asked()).toHaveLength(1));
    send({ type: 'grant', scopes: ['mcp:Draw/listBoards'] });
    answers.push({ ok: true, data: { data: 1, asOf: 'x' } });
    send({ type: 'res', id: asked()[0].id, ok: false, error: { code: 'scope', message: 'no' } });
    await vi.waitFor(() => expect(w.seen.at(-1)).toEqual([1, null]));
    expect(asked()).toHaveLength(2);
  });
});
