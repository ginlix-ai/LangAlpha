import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { PageToViewer } from '../../html/pageProtocol';
import { PressTracker, type PressHost } from '../pressTracker';
import { regionSpots, type RegionSurfaces } from '../region/regionSpots';
import { ViewerPage } from '../viewerPage';

/** A page 400 by 200 at (100, 50) that reads one block of words on its left half. */
function content(): { el: HTMLElement; surfaces: RegionSurfaces } {
  const el = document.createElement('div');
  el.getBoundingClientRect = () => new DOMRect(100, 50, 400, 200);
  document.body.appendChild(el);
  const on = { el, page: 1 };
  return {
    el,
    surfaces: {
      points: false,
      at: () => on,
      of: () => on,
      blockAt: (x) => (x < 300 ? { surface: on, edges: { left: 140, top: 70, right: 300, bottom: 110 }, quote: 'Revenue rose 12%.' } : null),
    },
  };
}

function pointer(type: string, x: number, y: number, more: PointerEventInit = {}): PointerEvent {
  // jsdom has no PointerEvent: a mouse event with the pointer's fields serves.
  const e = new MouseEvent(type, { bubbles: true, cancelable: true, clientX: x, clientY: y, button: 0, buttons: 1, ...more });
  Object.assign(e, { pointerId: 1, pointerType: 'mouse' });
  return e as PointerEvent;
}

describe('a viewer whose spots are read off the page', () => {
  let sent: PageToViewer[];
  let el: HTMLElement;
  let detach: () => void;

  beforeEach(() => {
    sent = [];
    const made = content();
    el = made.el;
    // The marks the page lays have a box only where the surface gives them one.
    const rect = (target: Element) => {
      const box = JSON.parse((target as HTMLElement).dataset.box ?? 'null');
      return box ? new DOMRect(100 + box.x * 400, 50 + box.y * 200, box.w * 400, box.h * 200) : new DOMRect(100, 50, 400, 200);
    };
    vi.spyOn(Element.prototype, 'getBoundingClientRect').mockImplementation(function (this: Element) { return rect(this); });
    document.elementFromPoint = () => el;
    const page = new ViewerPage(el, el, regionSpots(made.surfaces), {
      path: 'a.pdf', emit: (m) => sent.push(m), schedule: (run) => { run(); return () => {}; },
    });
    detach = page.attach();
    page.handle({ type: 'page:comment-mode', on: true });
  });

  afterEach(() => {
    detach();
    vi.restoreAllMocks();
    document.body.innerHTML = '';
  });

  it('outlines the block under a moving pointer, with no element crossed', () => {
    el.dispatchEvent(pointer('pointermove', 200, 90, { buttons: 0 }));
    expect(sent.at(-1)).toMatchObject({ type: 'page:hover', hover: { rect: { x: 40, y: 20, width: 160, height: 40 } } });
  });

  it('picks the block a click is on as a box with its words, and nothing on blank paper', () => {
    el.dispatchEvent(new MouseEvent('click', { bubbles: true, cancelable: true, clientX: 200, clientY: 90, detail: 1 }));
    expect(sent.at(-1)).toMatchObject({
      type: 'page:pick',
      anchor: { kind: 'region', boxes: [{ page: 1, x: 0.1, y: 0.1, w: 0.4, h: 0.2, quote: 'Revenue rose 12%.' }] },
    });
    const before = sent.length;
    el.dispatchEvent(new MouseEvent('click', { bubbles: true, cancelable: true, clientX: 400, clientY: 90, detail: 1 }));
    expect(sent.slice(before).some((m) => m.type === 'page:pick')).toBe(false);
  });
});

describe('a press whose selection the page makes itself', () => {
  function tracker(over: Partial<PressHost>) {
    const el = document.createElement('div');
    el.innerHTML = '<span>Revenue rose</span><span>12% to $338M</span>';
    document.body.appendChild(el);
    const [first, second] = [...el.children].map((s) => s.firstChild as Text) as [Text, Text];
    // Left of 200 is in the first span, right of it in the second, a character every ten pixels.
    const caret = (x: number) => (x < 200 ? { node: first, offset: Math.round((x - 100) / 10) } : { node: second, offset: Math.round((x - 200) / 10) });
    const host: PressHost = {
      mode: () => true,
      extending: () => false,
      readKeys: () => {},
      selectsWords: () => true,
      picksWord: () => false,
      selection: (x) => ({ start: caret(x), to: caret }),
      began: () => {},
      dragging: () => {},
      area: vi.fn(),
      words: vi.fn(),
      send: vi.fn(),
      ...over,
    };
    return { press: new PressTracker(el, el, host), host, el };
  }

  afterEach(() => {
    window.getSelection()?.removeAllRanges();
    document.body.innerHTML = '';
  });

  it('selects from where the press began to the pointer, and keeps the browser from starting a selection of its own', () => {
    const { press, host } = tracker({});
    press.down(pointer('pointerdown', 180, 20));
    const down = new MouseEvent('mousedown', { cancelable: true, button: 0, detail: 1 });
    press.mouseDown(down);
    expect(down.defaultPrevented).toBe(true);
    press.move(pointer('pointermove', 230, 22));
    expect(String(window.getSelection())).toBe('rose12%');
    press.move(pointer('pointermove', 120, 22));
    expect(String(window.getSelection())).toBe('venue ');
    press.up(pointer('pointerup', 120, 22));
    expect(host.words).toHaveBeenCalledWith(1);
  });

  it('leaves the selection to the browser where the viewer names no place to start from', () => {
    const { press } = tracker({ selection: () => null });
    press.down(pointer('pointerdown', 180, 20));
    const down = new MouseEvent('mousedown', { cancelable: true, button: 0, detail: 1 });
    press.mouseDown(down);
    expect(down.defaultPrevented).toBe(false);
    press.move(pointer('pointermove', 230, 22));
    expect(String(window.getSelection())).toBe('');
  });

  it('lets a double-click select its word where it picks one, and numbers that press as its own', () => {
    const { press, host } = tracker({ picksWord: () => true });
    press.down(pointer('pointerdown', 180, 20));
    press.mouseDown(new MouseEvent('mousedown', { cancelable: true, button: 0, detail: 1 }));
    press.up(pointer('pointerup', 180, 20));
    press.down(pointer('pointerdown', 180, 20));
    const second = new MouseEvent('mousedown', { cancelable: true, button: 0, detail: 2 });
    press.mouseDown(second);
    expect(second.defaultPrevented).toBe(false);
    expect(press.wordPress()).toBe(2);
    expect(host.send).toHaveBeenLastCalledWith({ type: 'page:press', press: 2 });
    const third = new MouseEvent('mousedown', { cancelable: true, button: 0, detail: 3 });
    press.mouseDown(third);
    expect(third.defaultPrevented).toBe(true);
    expect(press.wordPress()).toBeNull();
  });

  it('picks no word on a double-click that lands off the words, whatever was selected before it', () => {
    const { press } = tracker({ picksWord: () => false });
    press.down(pointer('pointerdown', 180, 20));
    press.mouseDown(new MouseEvent('mousedown', { cancelable: true, button: 0, detail: 1 }));
    press.up(pointer('pointerup', 180, 20));
    press.down(pointer('pointerdown', 180, 20));
    const second = new MouseEvent('mousedown', { cancelable: true, button: 0, detail: 2 });
    press.mouseDown(second);
    expect(second.defaultPrevented).toBe(true);
    expect(press.wordPress()).toBeNull();
  });

  it('takes the focus from a field elsewhere on the press it keeps from the browser', () => {
    const field = document.createElement('input');
    document.body.appendChild(field);
    field.focus();
    const { press } = tracker({});
    press.down(pointer('pointerdown', 180, 20));
    const down = new MouseEvent('mousedown', { cancelable: true, button: 0, detail: 1 });
    press.mouseDown(down);
    expect(down.defaultPrevented).toBe(true);
    expect(document.activeElement).toBe(document.body);
    press.up(pointer('pointerup', 180, 20));
  });
});
