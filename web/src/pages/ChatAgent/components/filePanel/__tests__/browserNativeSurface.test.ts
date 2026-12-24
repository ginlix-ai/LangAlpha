import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { BrowserPage } from '@/lib/desktop';
import { holdOverlay } from '@/lib/overlayLayer';
import { BrowserViewSession } from '../browserStream';
import { fakeNativeHost } from './fakeNativeHost';
import type { BrowserControlAction, BrowserViewAnswer } from '../../../utils/api/sandbox';

// The native page placed over a stage in the panel, which needs a document:
// the session's other native tests run without one (browserStream.test.ts).

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'Date'] });
});

afterEach(() => {
  vi.useRealTimers();
});

const PAGE: BrowserPage = {
  url: 'https://example.com/a',
  tabs: [{ id: 't-1', url: 'https://example.com/a', active: true }],
  needsChrome: false,
};

const native = (): BrowserViewAnswer => ({ state: 'running', url: 'https://view.example.com/b/tok', native: true });

function shown() {
  const app = fakeNativeHost();
  const control = vi.fn(async (_holder: string, action: BrowserControlAction) => action !== 'release');
  const session = new BrowserViewSession();
  session.watch({
    ask: async () => native(),
    control,
    fit: async (_viewer, size) => ({ size, kept: false }),
    close: async () => null,
    navigate: async () => null,
    local: true,
    computer: 'computer-1',
    native: app.host,
  });
  const stage = document.createElement('div');
  stage.getBoundingClientRect = () => ({ left: 0, top: 0, width: 600, height: 800, right: 600, bottom: 800, x: 0, y: 0, toJSON: () => ({}) }) as DOMRect;
  const settle = () => vi.advanceTimersByTimeAsync(0);
  return { ...app, control, session, stage, settle };
}

describe('the native page placed over the panel', () => {
  it('listens again for a touch whose take was refused', async () => {
    const h = shown();
    await h.settle();
    const unplace = h.session.native.place(h.stage);
    h.control.mockResolvedValueOnce(false);
    h.touch();
    await h.settle();
    expect(h.session.getSnapshot().control).toBe('none');
    expect(h.host.armTouch).toHaveBeenCalledTimes(1);
    h.touch();
    await h.settle();
    expect(h.session.getSnapshot().control).toBe('held');
    unplace();
  });

  it("lists the app's tabs for the row of tabs, and how many the computer closed to make room", async () => {
    const h = shown();
    await h.settle();
    h.push({
      ...PAGE,
      tabs: [
        { id: 't-1', url: 'https://example.com/a', title: 'A', active: false, loading: false },
        { id: 't-2', url: 'https://example.com/b', title: 'B', active: true, loading: true },
      ],
      closedForRoom: 2,
    });
    expect(h.session.getSnapshot().tabs).toEqual([
      { id: 't-1', url: 'https://example.com/a', title: 'A', active: false, loading: false },
      { id: 't-2', url: 'https://example.com/b', title: 'B', active: true, loading: true },
    ]);
    expect(h.session.getSnapshot().closedForRoom).toBe(2);
    // A shell from before the row says no title, loading or count.
    h.push(PAGE);
    expect(h.session.getSnapshot().tabs).toEqual([{ id: 't-1', url: 'https://example.com/a', title: '', active: true, loading: false }]);
    expect(h.session.getSnapshot().closedForRoom).toBe(2);
    h.push({ ...PAGE, tabs: [] });
    expect(h.session.getSnapshot().tabs).toEqual([]);
  });

  it('is placed again once the app has a tab, where it was placed before there was one', async () => {
    const h = shown();
    await h.settle();
    const unplace = h.session.native.place(h.stage);
    expect(h.host.show).toHaveBeenCalledTimes(1);
    h.push(PAGE);
    expect(h.host.show).toHaveBeenCalledTimes(2);
    h.push(PAGE);
    expect(h.host.show).toHaveBeenCalledTimes(2);
    unplace();
  });

  it('follows a stage that moves without resizing, as a panel sliding in moves it, and sends nothing for a frame where it stayed', async () => {
    const frames: FrameRequestCallback[] = [];
    vi.spyOn(window, 'requestAnimationFrame').mockImplementation((cb) => frames.push(cb));
    const cancel = vi.spyOn(window, 'cancelAnimationFrame').mockImplementation(() => {});
    const step = () => frames.splice(0).forEach((cb) => cb(0));
    const h = shown();
    await h.settle();
    let left = 400;
    h.stage.getBoundingClientRect = () => ({ left, top: 0, width: 600, height: 800, right: left + 600, bottom: 800, x: left, y: 0, toJSON: () => ({}) }) as DOMRect;
    const unplace = h.session.native.place(h.stage);
    expect(h.host.show).toHaveBeenLastCalledWith({ x: 400, y: 0, width: 600, height: 800 });
    step();
    expect(h.host.show).toHaveBeenCalledTimes(1);
    left = 0;
    step();
    expect(h.host.show).toHaveBeenCalledTimes(2);
    expect(h.host.show).toHaveBeenLastCalledWith({ x: 0, y: 0, width: 600, height: 800 });
    unplace();
    expect(cancel).toHaveBeenCalled();
    vi.restoreAllMocks();
  });

  it('asks again for a cover the app could not apply, while the overlay stays open', async () => {
    const h = shown();
    await h.settle();
    h.host.cover.mockResolvedValueOnce(null).mockResolvedValueOnce('data:image/jpeg;base64,AAAA');
    const unplace = h.session.native.place(h.stage);
    const release = holdOverlay(null);
    await h.settle();
    expect(h.host.cover).toHaveBeenCalledTimes(1);
    expect(h.session.native.getStill()).toBeNull();
    await vi.advanceTimersByTimeAsync(200);
    expect(h.host.cover).toHaveBeenCalledTimes(2);
    expect(h.session.native.getStill()).toBe('data:image/jpeg;base64,AAAA');
    release();
    unplace();
  });

  it('tells the app the hold is the person\'s once granted, and not once it ends, so their input reaches the page only then', async () => {
    const h = shown();
    await h.settle();
    const setHeld = h.host.setHeld;
    const unplace = h.session.native.place(h.stage);
    expect(setHeld.mock.calls).toEqual([[false]]);
    h.touch();
    expect(h.session.getSnapshot().control).toBe('taking');
    expect(setHeld).toHaveBeenCalledTimes(1);
    await h.settle();
    expect(h.session.getSnapshot().control).toBe('held');
    expect(setHeld.mock.calls.at(-1)).toEqual([true]);
    h.handBack();
    expect(h.session.getSnapshot().control).toBe('none');
    expect(setHeld.mock.calls.at(-1)).toEqual([false]);
    // A take the server refused leaves the app keeping input off the page.
    h.control.mockResolvedValueOnce(false);
    h.touch();
    await h.settle();
    expect(setHeld.mock.calls.at(-1)).toEqual([false]);
    expect(setHeld.mock.calls.filter(([on]) => on)).toHaveLength(1);
    unplace();
    expect(setHeld.mock.calls.at(-1)).toEqual([false]);
  });

  it('hears Cmd+T in the native page only on the watch it shows', async () => {
    const h = shown();
    await h.settle();
    const heard = vi.fn();
    const off = h.session.native.subscribeNewTab(heard);
    h.newTab();
    expect(heard).toHaveBeenCalledTimes(1);
    h.session.native.stop();
    h.newTab();
    off();
    expect(heard).toHaveBeenCalledTimes(1);
  });

  it('says a hold it already has to the app it is placed in again', async () => {
    const h = shown();
    await h.settle();
    const setHeld = h.host.setHeld;
    h.session.native.place(h.stage)();
    h.touch();
    await h.settle();
    expect(h.session.getSnapshot().control).toBe('held');
    setHeld.mockClear();
    const unplace = h.session.native.place(h.stage);
    expect(setHeld.mock.calls).toEqual([[true]]);
    unplace();
  });
});
