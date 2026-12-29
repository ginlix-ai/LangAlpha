import { afterEach, beforeEach, expect, it, vi } from 'vitest';

type Report = (entries: Array<{ target: Element; isIntersecting: boolean }>) => void;

let report: Report;
const observe = vi.fn();
const unobserve = vi.fn();
const made = vi.fn();

beforeEach(() => {
  vi.resetModules();
  vi.stubGlobal('IntersectionObserver', class {
    constructor(callback: Report) { report = callback; made(); }
    observe = observe;
    unobserve = unobserve;
  });
});

afterEach(() => {
  vi.unstubAllGlobals();
  vi.clearAllMocks();
});

it('marks a box while it is out of view, and not while any of it shows', async () => {
  const { trackOffscreen } = await import('../offscreen');
  const box = document.createElement('div');
  trackOffscreen(box);
  // Unmarked until the browser has said where it is, so a modal blocks it.
  expect(box.hasAttribute('data-offscreen')).toBe(false);
  report([{ target: box, isIntersecting: false }]);
  expect(box.hasAttribute('data-offscreen')).toBe(true);
  report([{ target: box, isIntersecting: true }]);
  expect(box.hasAttribute('data-offscreen')).toBe(false);
});

it('watches every box with one observer, and lets a removed one go', async () => {
  const { trackOffscreen } = await import('../offscreen');
  const [first, second] = [document.createElement('div'), document.createElement('div')];
  const release = trackOffscreen(first);
  trackOffscreen(second);
  expect(made).toHaveBeenCalledTimes(1);
  release?.();
  expect(unobserve.mock.calls).toEqual([[first]]);
});
