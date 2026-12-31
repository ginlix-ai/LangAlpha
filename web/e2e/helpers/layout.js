import { expect } from '../fixtures.js';
import { sampleFrames, stopSampling } from './frameProbe.js';

/**
 * What DESIGN.md § Layout and § Dialogs ask of a screen, as far as a browser
 * can measure it: nothing leaves its box, a dialog shows its title and its
 * buttons, and what the reader pressed does not move.
 */

/** Runs in the page. A problem per line, named so the element can be found. */
function problemsIn(root, whole) {
  const SLACK = 1;
  const name = (el) => {
    const text = (el.textContent ?? '').trim().replace(/\s+/g, ' ').slice(0, 30);
    return `<${el.tagName.toLowerCase()} class="${String(el.getAttribute('class') ?? '').slice(0, 50)}">${text}`;
  };
  const style = (el) => getComputedStyle(el);
  const shown = (el) => {
    const box = el.getBoundingClientRect();
    return box.width > 1 && box.height > 1 && style(el).visibility !== 'hidden';
  };
  const clipsX = (el) => style(el).overflowX !== 'visible';
  const box = root.getBoundingClientRect();
  const problems = [];

  if (box.left < -SLACK || box.right > innerWidth + SLACK) problems.push('wider than the window');
  if (box.top < -SLACK || box.bottom > innerHeight + SLACK) problems.push('taller than the window');

  for (const el of [root, ...root.querySelectorAll('*')]) {
    if (!shown(el) || el.closest('svg') !== null && el.tagName !== 'svg') continue;
    const s = style(el);
    // A sideways scroll nobody asked for. A strip that means to scroll hides its bar.
    if (/auto|scroll/.test(s.overflowX) && el.scrollWidth > el.clientWidth + SLACK && s.scrollbarWidth !== 'none' && !el.matches('pre, textarea, code')) {
      problems.push(`scrolls sideways by ${el.scrollWidth - el.clientWidth}px: ${name(el)}`);
    }
    // Drawn past the edge, unless a box in between cuts it off there.
    if (el !== root && s.position !== 'fixed') {
      let cut = false;
      for (let up = el.parentElement; up && up !== root; up = up.parentElement) if (clipsX(up)) { cut = true; break; }
      const past = Math.round(Math.max(el.getBoundingClientRect().right - box.right, box.left - el.getBoundingClientRect().left));
      if (!cut && past > SLACK) problems.push(`${past}px past the edge: ${name(el)}`);
    }
    // A button whose words do not fit it.
    if (el.matches('button, a[data-slot=button]') && s.overflowX !== 'visible' && el.scrollWidth > el.clientWidth + SLACK && s.textOverflow !== 'ellipsis') {
      problems.push(`words cut off: ${name(el)}`);
    }
  }

  if (root.matches('[role=dialog], [role=alertdialog]')) {
    const inView = (el) => {
      const b = el.getBoundingClientRect();
      if (b.top < box.top - SLACK || b.bottom > box.bottom + SLACK || b.bottom > innerHeight + SLACK) return false;
      const hit = document.elementFromPoint(b.left + b.width / 2, b.top + b.height / 2);
      return !hit || el.contains(hit) || hit.contains(el);
    };
    const title = root.querySelector('[data-slot=dialog-title], h2, h3');
    if (title && shown(title) && !inView(title)) problems.push('its title is out of view');
    const footer = [...root.querySelectorAll('[data-slot=dialog-footer], [data-slot=dialog-buttons]')].filter(shown).at(-1);
    for (const button of footer?.querySelectorAll('button') ?? []) {
      if (shown(button) && !inView(button)) problems.push(`a button is out of view: ${name(button)}`);
    }
    // A drawer runs the height of the window, and its middle may scroll.
    const drawer = box.height >= innerHeight - SLACK;
    // Found by what scrolls, not by a marker a new shell could lack. A picker's
    // own list and a box to type in may scroll inside themselves.
    const scroller = [root, ...root.querySelectorAll('*')].find((el) => /auto|scroll/.test(style(el).overflowY)
      && el.scrollHeight > el.clientHeight + SLACK && el.clientHeight > box.height / 2 && !el.matches('textarea, [role=listbox], [role=tree], [role=radiogroup], [data-own-scroll]'));
    if (whole && !drawer && scroller) {
      problems.push(`does not fit by ${scroller.scrollHeight - scroller.clientHeight}px: cut it (DESIGN.md § Dialogs)`);
    }
  }
  return problems;
}

/** Nothing in `locator` leaves its box; a dialog keeps its title and buttons in
 *  view. `whole` also refuses a centred dialog that has to scroll. */
export async function expectFits(locator, { whole = false } = {}) {
  const source = problemsIn.toString();
  const problems = await locator.evaluate(
    (root, { source, whole }) => new Function(`return (${source})`)()(root, whole),
    { source, whole },
  );
  expect(problems, 'layout problems').toEqual([]);
}

/**
 * Runs `action` and reads the box of each of `still` every frame until `settle`
 * ms after it: none may move or change height by more than a pixel, on any frame.
 * `still` names each, so a failure says which one jumped.
 */
export async function expectStill(page, still, action, { settle = 600 } = {}) {
  const names = Object.keys(still);
  // Playwright's own wait for a box at rest: an entrance still playing is not the action's.
  for (const name of names) await still[name].hover({ trial: true });
  for (const name of names) await still[name].evaluate((el, name) => { (window.__still ??= {})[name] = el; }, name);
  await sampleFrames(page, (names) => Object.fromEntries(names.map((name) => {
    const box = window.__still[name].getBoundingClientRect();
    return [name, window.__still[name].isConnected ? [box.left, box.top, box.height] : null];
  })), names);
  await action();
  await page.waitForTimeout(settle);
  const samples = await stopSampling(page);
  expect(samples.length, 'frames sampled').toBeGreaterThan(5);
  const moved = names.flatMap((name) => {
    const first = samples[0][name];
    const off = samples.find((s) => !s[name] || s[name].some((v, i) => Math.abs(v - first[i]) > 1));
    if (!off) return [];
    if (!off[name]) return [`${name} was replaced after ${Math.round(off.t)}ms`];
    return [`${name} went from ${first.map(Math.round)} to ${off[name].map(Math.round)} (left, top, height) after ${Math.round(off.t)}ms`];
  });
  expect(moved, 'moved').toEqual([]);
}
