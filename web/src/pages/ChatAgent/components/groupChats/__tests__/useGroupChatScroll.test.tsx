/**
 * An older page joined on above holds the message on screen in place, however
 * late the draw that shows it comes after the read settles and whatever comes
 * in with it; a read that joined nothing leaves nothing to hold for a later
 * draw. A scroll to a message is not taken for the reader being where it
 * passes, follows its message, and gives way to the reader.
 */
import { afterEach, describe, expect, it, vi } from 'vitest';
import { act, renderHook } from '@testing-library/react';
import { useGroupChatScroll } from '../useGroupChatScroll';

afterEach(() => vi.unstubAllGlobals());

/** A 600 tall list whose messages stand at `at`, in the list's own height. */
function scroller(posts: Record<string, number>, height = 2000) {
  const box = { height, shown: 600, top: 0, at: { ...posts } };
  const el = document.createElement('div');
  const rect = (top: () => number, tall = 0) => () => ({ top: top(), bottom: top() + tall, height: tall }) as DOMRect;
  Object.defineProperties(el, {
    scrollHeight: { get: () => box.height },
    clientHeight: { get: () => box.shown },
    scrollTop: { get: () => box.top, set: (v: number) => { box.top = Math.max(0, Math.min(v, box.height - 600)); } },
  });
  el.getBoundingClientRect = rect(() => 0, 600);
  el.scrollTo = vi.fn() as never;
  document.body.replaceChildren(el);
  const rows = Object.fromEntries(Object.keys(posts).map((id) => {
    const row = document.createElement('div');
    row.dataset.postId = id;
    row.getBoundingClientRect = rect(() => (box.shown ? box.at[id] - box.top : 0));
    el.append(row);
    return [id, row];
  }));
  return { el, box, rows };
}

function open(posts: Record<string, number>, { hasMore = true, top = 100 } = {}) {
  const { el, box, rows } = scroller(posts);
  let redrawn!: () => void;
  vi.stubGlobal('ResizeObserver', class { constructor(cb: () => void) { redrawn = cb; } observe() {} disconnect() {} });
  let settle!: (v: boolean) => void;
  const scrollRef = { current: el };
  const contentRef = { current: document.createElement('div') };
  const loadOlder = vi.fn(() => new Promise<boolean>((r) => { settle = r; }));
  const view = renderHook((p: { firstKey: string; lastKey: string; loadingOlder: boolean }) => useGroupChatScroll({
    scrollRef, contentRef, ...p, lastMine: false, count: 10, hasMore, loadOlder, active: false,
  }), { initialProps: { firstKey: 'p2', lastKey: 'p9', loadingOlder: false } });
  const at = (to: number) => { box.top = to; act(() => view.result.current.onScroll()); };
  // Opened at the bottom, then scrolled.
  at(top);
  if (loadOlder.mock.calls.length) view.rerender({ firstKey: 'p2', lastKey: 'p9', loadingOlder: true });
  return {
    el, box, rows, at, loadOlder,
    result: view.result,
    redraw: () => act(() => redrawn()),
    settle: (joined: boolean) => act(async () => settle(joined)),
    /** Draws a page of 1000 above everything but `lead`, and `below` more under it. */
    join: (below = 0, lastKey = 'p9') => {
      box.height += 1000 + below;
      for (const id of Object.keys(box.at)) if (id !== 'lead') box.at[id] += 1000;
      view.rerender({ firstKey: 'p0', lastKey, loadingOlder: false });
    },
    draw: (firstKey: string) => view.rerender({ firstKey, lastKey: 'p9', loadingOlder: false }),
    press: (type: string, init?: KeyboardEventInit) => el.dispatchEvent(init ? new KeyboardEvent(type, init) : new Event(type)),
  };
}

describe('useGroupChatScroll: an older page', () => {
  it('holds the place for a page drawn after its read settled', async () => {
    const { box, settle, join } = open({ p2: 40, p3: 200 });
    await settle(true);
    join();
    expect(box.top).toBe(1100);
  });

  it('holds where the reader scrolled to while it was read', async () => {
    const { box, at, loadOlder, settle, join } = open({ p2: 40, p3: 200 });
    at(30);
    await settle(true);
    join();
    expect(box.top).toBe(1030);
    expect(loadOlder).toHaveBeenCalledTimes(1);
  });

  it('holds the place when messages come in below, before it or with it', async () => {
    const { box, redraw, settle, join } = open({ p2: 40, p3: 200 });
    box.height += 200;
    redraw();
    await settle(true);
    join(200, 'p10');
    expect(box.top).toBe(1100);
  });

  it('leaves a reader at the message above the list, which the page joins under', async () => {
    const { box, at, settle, join } = open({ lead: 16, p2: 200 });
    at(0);
    await settle(true);
    join();
    expect(box.top).toBe(0);
  });

  it('goes on to the message a scroll was on its way to', async () => {
    const { result, el, rows, settle, join } = open({ p2: 40, p3: 500 });
    act(() => result.current.toRow(rows.p3));
    expect(el.scrollTo).toHaveBeenLastCalledWith({ top: 200, behavior: 'smooth' });
    await settle(true);
    join();
    expect(el.scrollTo).toHaveBeenLastCalledWith({ top: 1200, behavior: 'smooth' });
  });

  it('leaves a reader who scrolls on toward the message where they are', async () => {
    const { result, el, box, rows, at, press, settle, join } = open({ p2: 40, p3: 500 });
    act(() => result.current.toRow(rows.p3));
    const sent = vi.mocked(el.scrollTo).mock.calls.length;
    press('wheel');
    at(160);
    await settle(true);
    join();
    expect(box.top).toBe(1160);
    expect(el.scrollTo).toHaveBeenCalledTimes(sent);
  });

  it('holds nothing for a later draw when the read joined nothing', async () => {
    const { box, at, settle, draw } = open({ p2: 40, p7: 400 });
    at(60);
    await settle(false);
    // A window read anew changes the first message, with no page read before it.
    box.at.p7 = 900;
    draw('p7');
    expect(box.top).toBe(60);
  });
});

describe('useGroupChatScroll: a scroll to a message', () => {
  /** At the bottom, on its way to `p5`, which the middle takes at 200. */
  function heading(posts: Record<string, number> = { p5: 500 }) {
    const list = open(posts, { hasMore: false, top: 1400 });
    act(() => list.result.current.toRow(list.rows.p5));
    return list;
  }

  it('goes to the words of a message too long for the middle', () => {
    const { el, rows, result, redraw } = heading();
    rows.p5.getBoundingClientRect = () => ({ top: -900, height: 2000 }) as DOMRect;
    let top = -100;
    result.current.toRow(rows.p5, () => ({ getBoundingClientRect: () => ({ top }) }) as Range);
    // A third of the way down the 600 shown.
    expect(el.scrollTo).toHaveBeenLastCalledWith({ top: 1100, behavior: 'smooth' });
    // Found again where the message draws them anew.
    top = -300;
    redraw();
    expect(el.scrollTo).toHaveBeenLastCalledWith({ top: 900, behavior: 'smooth' });
  });

  it.each([null, 'Shift'])('is not pulled back by a redraw while it is still near the bottom it leaves (%s)', (key) => {
    const { box, at, redraw, press } = heading();
    if (key) press('keydown', { key });
    // The event of the scroll before it, then its own first steps.
    for (const top of [1400, 1399, 1370, 200]) {
      at(top);
      redraw();
      expect(box.top).toBe(top);
    }
  });

  it('goes on once its chat is shown again, where another was opened on the way', () => {
    const { el, box, at, redraw } = heading();
    at(900);
    const sent = vi.mocked(el.scrollTo).mock.calls.length;
    box.shown = 0;
    redraw();
    expect(el.scrollTo).toHaveBeenCalledTimes(sent);
    box.shown = 600;
    redraw();
    expect(el.scrollTo).toHaveBeenCalledTimes(sent + 1);
    expect(el.scrollTo).toHaveBeenLastCalledWith({ top: 200, behavior: 'smooth' });
    expect(box.top).toBe(900);
  });

  it('is not ended by Space pressing a button in a message', () => {
    const { el, box, rows, redraw } = heading();
    const button = rows.p5.appendChild(document.createElement('button'));
    button.dispatchEvent(new KeyboardEvent('keydown', { key: ' ', bubbles: true }));
    box.height += 600;
    box.at.p5 += 600;
    redraw();
    expect(el.scrollTo).toHaveBeenLastCalledWith({ top: 800, behavior: 'smooth' });
  });

  it('follows its message as what is drawn above it grows', () => {
    const { el, box, at, redraw } = heading();
    at(900);
    box.height += 600;
    box.at.p5 += 600;
    redraw();
    expect(el.scrollTo).toHaveBeenLastCalledWith({ top: 800, behavior: 'smooth' });
  });

  it('takes the end of a list that now stops short of it for the bottom, which then holds', () => {
    const { result, el, box, rows, at, redraw } = open({ p5: 1500 }, { hasMore: false, top: 300 });
    act(() => result.current.toRow(rows.p5));
    expect(el.scrollTo).toHaveBeenLastCalledWith({ top: 1200, behavior: 'smooth' });
    box.height = 1500;
    redraw();
    expect(el.scrollTo).toHaveBeenLastCalledWith({ top: 900, behavior: 'smooth' });
    at(900);
    box.height = 1700;
    redraw();
    expect(box.top).toBe(1100);
  });

  it.each([['wheel', undefined], ['keydown', { key: 'End' }]])('gives way to a reader who goes back to the bottom, which then holds (%s)', (type, init) => {
    const { box, at, redraw, press } = heading();
    at(900);
    press(type, init);
    at(1400);
    box.height = 2300;
    redraw();
    expect(box.top).toBe(1700);
  });
});
