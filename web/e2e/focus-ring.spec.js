/**
 * A focus ring is the mouse cursor for someone navigating by keyboard, so it
 * has to be there for them and absent for everyone else. Both halves break
 * silently and neither is visible from inside a component.
 *
 * The half that broke: Radix hands focus back to the trigger when an overlay
 * closes, and Chromium propagates :focus-visible across a programmatic focus
 * move. So a menu opened and dismissed entirely with the mouse left its trigger
 * ringed until the next click, on every dropdown in the app. Nothing about that
 * is expressible in CSS, and a screenshot of the ring looks identical whether
 * it was earned by a keystroke or not. This is the only place the difference
 * can be measured.
 *
 * The other half is the one an over-eager fix takes out. Suppressing the
 * restore unconditionally would pass every mouse assertion below and leave
 * keyboard users pressing Escape into nowhere, so the keyboard cases are not
 * balance: they are the thing most at risk.
 */
import { test, expect, mockAPI } from './fixtures.js';
import { edgeOn, keyboardFocus, outlineOn, tabTo, unpainted } from './helpers/focusPaint.js';
import { sampleWorkspace } from './helpers/mockResponses.js';
import { TH, WS, chatViewOverrides, replayNothing } from './helpers/chatScenario.js';

// The account button in the sidebar footer, chosen because it is a plain
// DropdownMenu over the shared ui/ wrapper -- whatever is true here is true of
// the other call sites, which is the point of fixing it in the wrapper.
const ROW = '.sidebar-account-row';

// Somewhere in the page body with nothing interactive under it.
const EMPTY = { x: 760, y: 300 };

// A route's content mounts from its own lazily loaded chunk after the shell
// has painted, and on a loaded machine that first paint outlasts the 5s
// default: under CPU contention the dashboard's fields, the Workspaces field
// and the settings select each failed to appear within it. So a wait for a
// page after navigating gets the budget the other specs give a first paint.
const FIRST_PAINT = { timeout: 15_000 };

// The Workspaces search box shows only once there is a workspace to search,
// and the default account holds Home alone. So the gallery opens on one.
async function openGallery(page) {
  await page.route(/\/api\/v1\/workspaces(?:\?|$)/, (route) => {
    if (route.request().method() !== 'GET') return route.fallback();
    const includeHome = new URL(route.request().url()).searchParams.get('include_home') === 'true';
    const home = { workspace_id: 'ws-home', name: 'Home', status: 'unbound', is_home: true, config: {} };
    const workspaces = includeHome ? [home, sampleWorkspace()] : [sampleWorkspace()];
    return route.fulfill({ json: { workspaces, total: workspaces.length, limit: 100, offset: 0 } });
  });
  await page.goto('/chat');
}

// The Browser tab with no browser open, which is its start page.
async function openBrowserStart(page) {
  await mockAPI(page, {
    ...chatViewOverrides({ workspaces: [sampleWorkspace({ computer_id: 'c-1' })] }),
    'GET /features': { features: [{ key: 'browser', enabled: true }] },
    'GET /computers': {
      computers: [{ computer_id: 'c-1', kind: 'cloud', name: 'Cloud computer', status: 'running', is_primary: true, workspace_count: 1 }],
    },
    [`POST /workspaces/${WS}/sandbox/browser-view`]: { state: 'idle' },
  });
  await replayNothing();
  await page.goto(`/chat/t/${TH}`);
  await page.locator('button[title="Workspace Files"]').click();
  await page.getByRole('button', { name: 'New tab', exact: true }).click({ button: 'right' });
  await page.getByRole('menuitem', { name: 'Browser' }).click();
}

/** Is a focus indicator actually painted on the element that holds focus? */
async function ringed(page) {
  return page.evaluate((sel) => {
    const row = document.querySelector(sel);
    if (!row) throw new Error('the account row is not on the page');
    return document.activeElement === row && row.matches(':focus-visible');
  }, ROW);
}

test.beforeEach(async ({ page }) => {
  await mockAPI(page);
  await page.goto('/dashboard');
  await expect(page.locator(ROW)).toBeVisible(FIRST_PAINT);
});

test.describe('a flow driven entirely by the mouse', () => {
  test('leaves no ring after choosing a menu item', async ({ page }) => {
    await page.click(ROW);
    // The regression lived here: this close returns focus to the trigger.
    await page.locator('[role="menuitem"]').first().click();
    await expect.poll(() => ringed(page)).toBe(false);
  });

  test('leaves no ring after dismissing the menu', async ({ page }) => {
    await page.click(ROW);
    await page.mouse.click(EMPTY.x, EMPTY.y);
    await expect.poll(() => ringed(page)).toBe(false);
  });

  test('leaves no ring on the click that opened it', async ({ page }) => {
    await page.click(ROW);
    await page.click(ROW);
    await expect.poll(() => ringed(page)).toBe(false);
  });
});

test.describe('a keyboard user still gets an indicator', () => {
  test('when focus lands on the row', async ({ page }) => {
    await page.keyboard.press('Escape');
    await page.locator(ROW).evaluate((el) => el.focus());
    await expect.poll(() => ringed(page)).toBe(true);
  });

  test('when they open the menu and press Escape', async ({ page }) => {
    await page.locator(ROW).evaluate((el) => el.focus());
    await page.keyboard.press('Enter');
    await expect(page.locator('[role="menuitem"]').first()).toBeVisible();
    // Escape must put them back where they were, still able to see where.
    await page.keyboard.press('Escape');
    await expect.poll(() => ringed(page)).toBe(true);
  });
});

/**
 * The chart half. Inside an SVG, Chromium paints its own focus ring on plain
 * :focus -- it does not gate that on :focus-visible the way it does for HTML.
 * So a mouse click on a chart draws a ring where the same click on a button
 * draws nothing, and no amount of :focus-visible styling reaches it.
 *
 * Which node the click lands on is the part that is easy to get wrong: recharts
 * 3.8 stacks its z-index layers as `<g tabindex="-1">` inside the surface, so a
 * click on a bar focuses the layer, not the surface. The rule covering that is
 * one space in a selector (`svg :focus...`) and reads like a typo. It shipped
 * missing once and took three rounds of screenshots to find, with the whole
 * unit suite green throughout: jsdom does not paint UA outlines, so this is the
 * only place the difference exists.
 *
 * The clicks below have to be real. A programmatic .focus() matches
 * :focus-visible and is caught by the tabindex="-1" rule instead, which passes
 * whether or not the rule under test is present.
 *
 * The fixture is hand-built rather than a rendered chart on purpose: what is
 * under test is the stylesheet, and coupling it to market-data mocks would let
 * it pass vacuously the day that data stops arriving.
 */
const BAR = '#chart-fixture rect';
const BEFORE = '#before-fixture';
const PLAIN = '#plain-fixture';

// Where the fixture sits, so a click can be aimed at plot space with no bar
// under it -- the other way a chart takes focus from the mouse.
const CHART = { x: 600, y: 200, w: 200, h: 100 };
const BAR_BOX = { x: 10, y: 10, w: 100, h: 40 };
const EMPTY_PLOT = { x: CHART.x + CHART.w - 20, y: CHART.y + CHART.h - 20 };

/** A recharts surface, reduced to the parts the focus rules actually select. */
async function mountChartFixture(page, chart, bar) {
  await page.evaluate(({ chart, bar }) => {
    const NS = 'http://www.w3.org/2000/svg';
    const fixed = (css) => `position:fixed;z-index:9999;${css}`;

    // Tab lands here first, so the next Tab is a real keyboard entry into the
    // chart rather than a programmatic focus that would prove nothing.
    const before = document.createElement('button');
    before.id = 'before-fixture';
    before.type = 'button';
    before.textContent = 'before';
    before.setAttribute('style', fixed(`top:${chart.y - 40}px;left:${chart.x}px`));

    const svg = document.createElementNS(NS, 'svg');
    svg.id = 'chart-fixture';
    svg.setAttribute('class', 'recharts-surface');
    svg.setAttribute('role', 'application');
    svg.setAttribute('tabindex', '0');
    svg.setAttribute('style', fixed(`top:${chart.y}px;left:${chart.x}px;width:${chart.w}px;height:${chart.h}px`));

    const layer = document.createElementNS(NS, 'g');
    layer.setAttribute('class', 'recharts-zIndex-layer_300');
    layer.setAttribute('tabindex', '-1');
    const rect = document.createElementNS(NS, 'rect');
    for (const [k, v] of [['x', bar.x], ['y', bar.y], ['width', bar.w], ['height', bar.h]]) {
      rect.setAttribute(k, String(v));
    }
    rect.setAttribute('fill', 'currentColor');
    layer.appendChild(rect);
    svg.appendChild(layer);

    // The control the chart surface has to agree with: one baseline rule
    // serves both, and this is what proves it still does.
    const plain = document.createElement('button');
    plain.id = 'plain-fixture';
    plain.type = 'button';
    plain.textContent = 'reference';
    plain.setAttribute('style', fixed(`top:${chart.y + chart.h + 20}px;left:${chart.x}px`));

    document.body.append(before, svg, plain);
  }, { chart, bar });
}

/** What is focused right now, and the outline actually computed on it. */
test.describe('a chart clicked with the mouse', () => {
  test.beforeEach(async ({ page }) => {
    await mountChartFixture(page, CHART, BAR_BOX);
  });

  test('leaves no ring on the layer a click on a bar lands in', async ({ page }) => {
    await page.locator(BAR).click();
    const el = await outlineOn(page);
    // If this is the surface, the fixture stopped reproducing the real bug.
    expect({ tag: el.tag, tabindex: el.tabindex }).toEqual({ tag: 'g', tabindex: '-1' });
    // `auto` is the UA ring, in a blue this product uses nowhere.
    expect(el.style).toBe('none');
  });

  test('leaves no ring on the surface a click on empty plot space lands in', async ({ page }) => {
    await page.mouse.click(EMPTY_PLOT.x, EMPTY_PLOT.y);
    const el = await outlineOn(page);
    expect(el.tag).toBe('svg');
    expect(el.style).toBe('none');
  });
});

test.describe('a chart reached by keyboard', () => {
  test.beforeEach(async ({ page }) => {
    await mountChartFixture(page, CHART, BAR_BOX);
  });

  test('is a visible tab stop wearing the same ring as every other control', async ({ page }) => {
    await page.locator(BEFORE).focus();
    await page.keyboard.press('Tab');

    const surface = await outlineOn(page);
    expect(surface.tag).toBe('svg');
    expect(surface.style).toBe('solid');

    await page.locator(PLAIN).focus();
    const plain = await outlineOn(page);
    expect(plain.style).toBe('solid');
    // One baseline rule serves both; drift here means a chart grew its own.
    expect(surface.color).toBe(plain.color);
    expect(surface.width).toBe(plain.width);
  });
});

/**
 * The text-field half. A text field is the one control the browser always
 * matches :focus-visible on, a mouse click included: the heuristic exists so a
 * field about to receive typing looks focused, and it is spec behaviour, not a
 * quirk. So the baseline ring reached all 33 raw inputs the moment their
 * `outline-none` came off, and a click drew a ring the same click on a button
 * would not. No selector can separate those two cases, which is why the fix
 * stamps how focus arrived and why this file is the only place it is visible.
 *
 * The keyboard cases below are again the ones most at risk: suppressing the
 * ring on every text field would satisfy every mouse assertion here and leave
 * a keyboard user with a caret for an indicator.
 */
const COMPOSER = '.chat-input-container textarea';
// The ticker filter in the dashboard's news feed: a bare field in a pill that
// takes both its ring (`rings-within`) and its edge (`owns-its-edge`), on the
// page every test here opens on.
const NEWS_BOX = '.dash-news .dash-field';
const NEWS = `${NEWS_BOX} > input`;
const WORKSPACE_SEARCH = 'input[placeholder="Search workspaces..."]';
// The pill around the Workspaces field: the field fills it, so the ring goes on
// the container. See the `rings-within` block at the bottom of this file.
const WORKSPACE_PILL = `.rings-within:has(> ${WORKSPACE_SEARCH})`;
// The name field of the Create Workspace modal: a call site of the shared
// ui/ Input, which drew a ring of its own rather than the baseline.
const SHARED_INPUT = '[role=dialog] input[data-slot="input"]';
const BROWSER_BOX = '.browser-start-box';
const BROWSER_START = `${BROWSER_BOX} > input`;

/**
 * One row per kind of text field in the app; `open` is how to get to it, and
 * `rings` names the element the indicator lands on when it is not the field.
 */
const CLICKED = [
  { field: 'the news feed ticker filter', sel: NEWS, rings: NEWS_BOX },
  { field: 'the chat composer', sel: COMPOSER },
  {
    field: 'the Workspaces search box',
    sel: WORKSPACE_SEARCH,
    rings: WORKSPACE_PILL,
    open: openGallery,
  },
  { field: "the Browser tab's start page", sel: BROWSER_START, rings: BROWSER_BOX, open: openBrowserStart },
  {
    // The shared primitive is the other half of the app's text fields: it drew
    // its own `focus-visible:ring-2` rather than the baseline, on the same
    // always-on pseudo-class, so it rang on a click for its own reasons.
    field: 'a shared ui/ Input',
    sel: SHARED_INPUT,
    edge: true,
    open: async (page) => {
      await page.goto('/chat');
      await page.getByRole('button', { name: /new workspace/i }).first().click();
    },
  },
];

test.describe('a text field clicked with the mouse', () => {
  for (const { field, sel, rings, open, edge } of CLICKED) {
    test(`leaves no ring on ${field}`, async ({ page }) => {
      if (open) await open(page);
      const target = page.locator(sel);
      await expect(target).toBeVisible(FIRST_PAINT);

      // The resting paint is the reference, because "no ring" is not the same
      // question as "no outline": half the app draws its ring as a Tailwind
      // box-shadow, and `outline: none` cannot suppress one. Reading the shadow
      // against its own resting value is what makes restoring a `ring-2` on
      // this field fail here instead of passing quietly. Blurred first: the
      // start page's field takes focus as it opens.
      await target.blur();
      const resting = await outlineOn(page, sel);

      await target.click();
      const clicked = await outlineOn(page, sel);
      expect(clicked.focused).toBe(true);
      expect(unpainted(clicked.style, clicked.color)).toBe(true);
      // A field in a `rings-within` box never wears an outline itself, so the
      // read that can fail is the box's.
      if (rings) {
        const box = await outlineOn(page, rings);
        expect(unpainted(box.style, box.color)).toBe(true);
      }
      if (edge) {
        // A bordered field marks the click with its edge, not a ring: the
        // accent border and the one-pixel soft halo the focused-field rule in
        // tokens.css draws. A ring-2 is 2px, so the width is the tell.
        await expect.poll(() => edgeOn(page, sel)).toMatchObject({ accent: true, halo: true });
      } else {
        expect(clicked.shadow).toBe(resting.shadow);
      }
    });
  }
});

/**
 * The focused edge is a shadow, and a shadow draws on a field with no border
 * as well: a faint rectangle inside a box that is already lit. So a borderless
 * field inside an edge-owning box (the composer, the news feed's ticker pill, a
 * `rings-within` pill) must stay exactly as it rested, and the box is what
 * takes the edge. This is the regression a global field rule reopens first.
 * The composer owns its edge to keep it neutral: its pills open menus against
 * it, and an accent edge beside them competes for the eye.
 */
test.describe('a borderless field inside a box that owns the edge', () => {
  const BOXED = [
    { field: 'the chat composer', sel: COMPOSER, box: '.chat-input-container', lit: false },
    { field: 'the news feed ticker filter', sel: NEWS, box: NEWS_BOX },
    {
      field: 'the Workspaces search box',
      sel: WORKSPACE_SEARCH,
      box: WORKSPACE_PILL,
      open: openGallery,
    },
    { field: "the Browser tab's start page", sel: BROWSER_START, box: BROWSER_BOX, open: openBrowserStart },
  ];

  for (const { field, sel, box, open, lit = true } of BOXED) {
    test(`keeps ${field} quiet and ${lit ? 'lights' : 'leaves'} its box on a click`, async ({ page }) => {
      if (open) await open(page);
      const target = page.locator(sel);
      await expect(target).toBeVisible(FIRST_PAINT);
      await target.blur();
      const restingBox = lit ? null : await edgeOn(page, box);
      const resting = await outlineOn(page, sel);

      await target.click();
      const clicked = await outlineOn(page, sel);
      expect(clicked.focused).toBe(true);
      expect(unpainted(clicked.style, clicked.color)).toBe(true);
      expect(clicked.shadow).toBe(resting.shadow);
      if (lit) await expect.poll(() => edgeOn(page, box)).toMatchObject({ accent: true, halo: true });
      else expect(await edgeOn(page, box)).toEqual(restingBox);
    });
  }
});

test.describe('a text field reached by keyboard', () => {
  // The mouse cases above are the ones a regression re-opens; these are the
  // ones an over-eager fix closes. Suppressing the ring on every text field
  // satisfies every assertion in the block above and leaves a keyboard user
  // with a caret for an indicator, so each field family has to answer both.
  for (const { field, sel, rings, open } of CLICKED) {
    test(`rings ${field}`, async ({ page }) => {
      if (open) await open(page);
      await expect(page.locator(sel)).toBeVisible(FIRST_PAINT);
      await keyboardFocus(page, sel);
      expect(await outlineOn(page, sel)).toMatchObject({ focused: true });
      // Held off under the pointer, the ring is still solid, only transparent.
      const ring = await outlineOn(page, rings ?? sel);
      expect(ring.style).toBe('solid');
      expect(unpainted(ring.style, ring.color)).toBe(false);
    });
  }

  test('wears the same ring as every other control', async ({ page }) => {
    // The tab order is only complete once the route has mounted; walking it
    // early wraps through a shorter ring and never arrives.
    await expect(page.locator(NEWS)).toBeVisible(FIRST_PAINT);
    // The dashboard's widgets put every row's attach button in the tab order.
    await tabTo(page, NEWS, 120);
    const field = await outlineOn(page, NEWS_BOX);
    expect(field.style).toBe('solid');

    // One baseline rule serves both; drift here means a field grew its own.
    // The reference is a plain button rather than a control off the page:
    // several draw their ring as an inset shadow instead (the account row
    // does), and an outline of `none` would make this pass vacuously.
    await page.evaluate(() => {
      const plain = document.createElement('button');
      plain.id = 'plain-text-reference';
      plain.type = 'button';
      plain.setAttribute('style', 'position:fixed;z-index:9999;top:8px;left:8px');
      document.body.append(plain);
    });
    await page.locator('#plain-text-reference').evaluate((el) => el.focus());
    const reference = await outlineOn(page);
    expect(reference.style).toBe('solid');
    expect(field.color).toBe(reference.color);
    expect(field.width).toBe(reference.width);
  });

  test('still rings after the click that focused it is followed by typing', async ({ page }) => {
    // The trap in gating on "last input device": typing is a keydown, so a
    // global flag would light the ring under the user mid-sentence. The
    // composer, because it wears its ring itself: on a `rings-within` field
    // the field's own outline is none whatever happens, so reading it would
    // pass vacuously.
    await page.click(COMPOSER);
    await page.keyboard.type('AAPL');
    const typed = await outlineOn(page, COMPOSER);
    expect(typed.focused).toBe(true);
    expect(unpainted(typed.style, typed.color)).toBe(true);
  });

  test('leaves an outline box for forced colors to repaint', async ({ page }) => {
    // Forced colors repaints outlines out of the system palette, but it cannot
    // paint one that was never drawn -- and it drops the box-shadow and
    // normalizes the border that would otherwise mark a clicked field, so the
    // outline is the last thing standing. Suppressing with `none` leaves a
    // high-contrast user a caret and nothing else, which is why the rule writes
    // a transparent 2px outline instead. Read from the computed style rather
    // than under emulation: emulating the media query does not perform the
    // colour substitution that makes the outline visible, so the substitution
    // is the browser's half of the contract and this is ours. The composer
    // for the reason the case above uses it.
    await page.click(COMPOSER);
    const clicked = await outlineOn(page, COMPOSER);
    expect(clicked.style).toBe('solid');
    expect(clicked.color).toMatch(/,\s*0\)$/);
  });
});

/**
 * A field that fills a bordered container has nowhere to put a ring of its own:
 * an outline on the field alone cuts across the container's border and leaves
 * the icon beside it outside the indicator. `rings-within` moves the ring onto
 * the container, and has to carry the same device gate the field does -- which
 * is the half a container rule is most likely to miss, since :focus-within has
 * no :focus-visible counterpart to inherit it from.
 */
test.describe('a field whose container is the indicator', () => {
  const PILL = WORKSPACE_PILL;

  test.beforeEach(async ({ page }) => {
    await openGallery(page);
    await expect(page.getByPlaceholder('Search workspaces...')).toBeVisible(FIRST_PAINT);
  });

  test('rings the Workspaces pill when the field inside it is tabbed to', async ({ page }) => {
    await keyboardFocus(page, `${PILL} > input`);
    expect(await outlineOn(page, PILL)).toMatchObject({ style: 'solid' });
  });

  test('leaves the pill unringed on a click, wearing the edge instead', async ({ page }) => {
    await page.getByPlaceholder('Search workspaces...').click();
    const clicked = await outlineOn(page, PILL);
    expect(unpainted(clicked.style, clicked.color)).toBe(true);
    await expect.poll(() => edgeOn(page, PILL)).toMatchObject({ accent: true, halo: true });
  });

  test('leaves the field itself unringed either way, so the two never stack', async ({ page }) => {
    const field = `${PILL} > input`;
    await keyboardFocus(page, field);
    expect(await outlineOn(page, field)).toMatchObject({ focused: true, style: 'none' });
  });
});

/**
 * The half that survives leaving the browser.
 *
 * Switching to another app does not release element focus, it parks it:
 * `document.activeElement` is unchanged across the whole trip, and the browser
 * fires a `focusout`/`focusin` pair around it as bookkeeping. That restoring
 * `focusin` is indistinguishable from any other, and by the time it arrives the
 * recorded device has been flipped to keyboard by the user's own typing -- so
 * the composer someone clicked, typed into, and left for the length of an agent
 * turn came back wearing the ring. It is the shape of bug that reads as "it
 * still happens sometimes": the trip out and back is what triggers it, and
 * nothing about the app does.
 *
 * The trip is synthesized because Playwright cannot make one. It pins every
 * page it drives to `Emulation.setFocusEmulationEnabled`, so a backgrounded tab
 * still believes it has focus and fires nothing -- verified by driving a real
 * Chrome with `osascript` instead, which is also where the sequence replayed
 * below was measured. Everything else here is real: the app, the stylesheet,
 * the click, the typing, and the paint that gets read back.
 */
const PARKED = [
  { field: 'the chat composer', sel: COMPOSER },
  { field: 'the news feed ticker filter', sel: NEWS, rings: NEWS_BOX },
];

/** What the browser fires around a trip out of the window and back. */
async function leaveWindowAndReturn(page) {
  await page.evaluate(() => {
    const el = document.activeElement;
    const pair = { bubbles: true, composed: true, relatedTarget: null };
    el.dispatchEvent(new FocusEvent('focusout', pair));
    window.dispatchEvent(new FocusEvent('blur'));
    window.dispatchEvent(new FocusEvent('focus'));
    el.dispatchEvent(new FocusEvent('focusin', pair));
  });
}

test.describe('a field left focused while the user is in another app', () => {
  for (const { field, sel, rings } of PARKED) {
    test(`comes back unringed on ${field}`, async ({ page }) => {
      await expect(page.locator(sel)).toBeVisible(FIRST_PAINT);
      const resting = await outlineOn(page, sel);
      await page.click(sel);
      // Typing is what makes this reachable: it flips the recorded device to
      // keyboard while focus sits still, so the restore has stale evidence to
      // read. Without it the trip is harmless and this passes unfixed.
      await page.keyboard.type('AAPL');
      await leaveWindowAndReturn(page);

      const returned = await outlineOn(page, sel);
      expect(returned.focused).toBe(true);
      expect(returned.shadow).toBe(resting.shadow);
      // A pill rings on its field's behalf, so the ring is read where it lands.
      const ring = rings ? await outlineOn(page, rings) : returned;
      expect(unpainted(ring.style, ring.color)).toBe(true);
    });
  }

  test('comes back still ringed for someone who tabbed to it', async ({ page }) => {
    // The over-eager fix passes every assertion above by never re-deciding at
    // all. A keyboard user has to leave and return to their own indicator.
    await expect(page.locator(COMPOSER)).toBeVisible(FIRST_PAINT);
    await keyboardFocus(page, COMPOSER);
    expect(await outlineOn(page, COMPOSER)).toMatchObject({ style: 'solid' });

    await leaveWindowAndReturn(page);
    expect(await outlineOn(page, COMPOSER)).toMatchObject({ focused: true, style: 'solid' });
  });

  test('leaves the next real focus move free to decide for itself', async ({ page }) => {
    // Passing over the restore must consume exactly one focusin. If the flag
    // outlives it, the first control the user reaches after coming back
    // inherits the verdict of the one they left.
    await expect(page.locator(COMPOSER)).toBeVisible(FIRST_PAINT);
    await page.click(COMPOSER);
    await page.keyboard.type('AAPL');
    await leaveWindowAndReturn(page);

    // The dashboard's widgets put every row's attach button in the tab order.
    await tabTo(page, ROW, 120);
    expect(await outlineOn(page, ROW)).toMatchObject({ focused: true });
    const ring = await outlineOn(page, ROW);
    expect(ring.style === 'solid' || ring.shadow !== 'none').toBe(true);
  });
});

/**
 * A <select> matches :focus-visible on a click the way a text field does, so a
 * click used to leave the app's ring sitting on it while the same click on a
 * button left nothing, on every native select in the app.
 *
 * Holding the ring off under the pointer is only half of it. Focus does not
 * move when someone clicks a select and then arrows it to a new option, so no
 * focusin fires, the record still says the mouse placed the focus, and the
 * control stays dark for a user who is now on the keyboard. What makes the
 * rule safe is the keydown refresh in lib/inputModality.ts, and the third test
 * here is the only place that difference exists -- the first two pass either
 * way.
 */
test.describe('a native select', () => {
  // The language field, the one native select on General. Named rather than
  // taken positionally so the helpers below stay strict: a selector matching
  // two controls should fail loudly, not silently pick one.
  const SELECT = 'select:has(option[value="zh-CN"])';

  test.beforeEach(async ({ page }) => {
    await page.goto('/settings?tab=general');
    await expect(page.locator(SELECT)).toBeVisible(FIRST_PAINT);
  });

  /**
   * Click the box itself. Playwright's `.click()` on a select opens the native
   * popup, an OS surface no assertion here can see past.
   */
  async function clickSelect(page) {
    const box = await page.locator(SELECT).boundingBox();
    await page.mouse.click(box.x + box.width / 2, box.y + box.height / 2);
  }

  test('wears no ring when the mouse focused it', async ({ page }) => {
    await clickSelect(page);
    const clicked = await outlineOn(page, SELECT);
    expect(clicked.focused).toBe(true);
    expect(unpainted(clicked.style, clicked.color)).toBe(true);
    // Transparent rather than none, for the forced-colors reason the fields
    // above are: the substitution needs an outline box to repaint.
    expect(clicked.style).toBe('solid');
  });

  test('rings when the keyboard focused it', async ({ page }) => {
    await keyboardFocus(page, SELECT);
    const tabbed = await outlineOn(page, SELECT);
    expect(tabbed.focused).toBe(true);
    expect(unpainted(tabbed.style, tabbed.color)).toBe(false);
  });

  test('rings again on the first key after a click, without focus moving', async ({ page }) => {
    await clickSelect(page);
    const clicked = await outlineOn(page, SELECT);
    expect(unpainted(clicked.style, clicked.color)).toBe(true);

    // The click left the option list up, and while it is the browser widget
    // owns the keyboard: on the Linux runner the arrow below never reaches the
    // page, on this machine it does. Escape hands the keys back either way,
    // and it is itself a keystroke on the same element, so whichever of the
    // two lands on the page is the one that does the refresh.
    await page.keyboard.press('Escape');
    // The gesture the refresh exists for: same element, same focus, keyboard
    // from here on.
    await page.keyboard.press('ArrowDown');
    const arrowed = await outlineOn(page, SELECT);
    expect(arrowed.focused).toBe(true);
    expect(unpainted(arrowed.style, arrowed.color)).toBe(false);
  });
});
