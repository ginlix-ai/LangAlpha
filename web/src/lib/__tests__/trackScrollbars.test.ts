import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { trackScrollbars } from '../trackScrollbars';

let stop: () => void;

beforeEach(() => {
  vi.useFakeTimers();
  stop = trackScrollbars();
});

afterEach(() => {
  stop();
  vi.useRealTimers();
});

it('reveals only the scrolling pane, renewing each pane independently', () => {
  const outer = document.createElement('div');
  const inner = document.createElement('div');
  outer.append(inner);
  document.body.append(outer);
  try {
    inner.dispatchEvent(new Event('scroll'));
    expect(inner).toHaveAttribute('data-scroll-active');
    expect(outer).not.toHaveAttribute('data-scroll-active');
    vi.advanceTimersByTime(400);
    outer.dispatchEvent(new Event('scroll'));
    vi.advanceTimersByTime(400);
    inner.dispatchEvent(new Event('scroll'));
    vi.advanceTimersByTime(500);
    expect(outer).not.toHaveAttribute('data-scroll-active');
    expect(inner).toHaveAttribute('data-scroll-active');
    vi.advanceTimersByTime(400);
    expect(inner).not.toHaveAttribute('data-scroll-active');
  } finally {
    outer.remove();
  }
});

it('marks the root for a viewport scroll', () => {
  document.dispatchEvent(new Event('scroll'));
  expect(document.documentElement).toHaveAttribute('data-scroll-active');
  vi.advanceTimersByTime(900);
  expect(document.documentElement).not.toHaveAttribute('data-scroll-active');
});

it('cancels pending hides when tracking stops so they cannot hide a later scroll', () => {
  document.dispatchEvent(new Event('scroll'));
  vi.advanceTimersByTime(400);
  stop();
  expect(document.documentElement).not.toHaveAttribute('data-scroll-active');
  stop = trackScrollbars();
  document.dispatchEvent(new Event('scroll'));
  vi.advanceTimersByTime(500);
  expect(document.documentElement).toHaveAttribute('data-scroll-active');
});
