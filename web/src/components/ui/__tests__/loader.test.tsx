/**
 * Locks the shared ticker, and that it draws without React: a tick that went
 * through React restarted whatever render it landed in, so a Suspense boundary
 * slower to fill than one tick never showed its content.
 */
import { lazy, Profiler, Suspense } from 'react';
import { render, screen, act } from '@testing-library/react';
import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { useMotionSafe } from '@/lib/reducedMotion';
import Loader from '../loader';

vi.mock('@/lib/reducedMotion', () => ({ useMotionSafe: vi.fn(() => true) }));

/** Holds the thread, as rendering a large part of a page does. */
function busy(ms: number) {
  for (const end = performance.now() + ms; performance.now() < end;);
}

const FRAME_COUNT = 10; // ASCII_FRAMES.length
const STEP_MS = (0.8 / FRAME_COUNT) * 1000; // default speed

describe('Loader shared ticker', () => {
  beforeEach(() => {
    vi.useFakeTimers();
  });
  afterEach(() => {
    vi.useRealTimers();
  });

  const glyph = () =>
    screen.getByRole('status').querySelector('.font-mono')?.textContent;

  it('advances through distinct frames instead of freezing at the first tick', () => {
    render(<Loader />);
    const seen = new Set<string>();
    seen.add(glyph()!);
    for (let i = 0; i < 3; i++) {
      act(() => {
        vi.advanceTimersByTime(STEP_MS + 1);
      });
      seen.add(glyph()!);
    }
    // 4 observations across 3 ticks must yield at least 3 distinct glyphs —
    // the frozen regression yields exactly 1.
    expect(seen.size).toBeGreaterThanOrEqual(3);
  });

  it('keeps one interval alive across ticks (no per-render churn)', () => {
    const setSpy = vi.spyOn(globalThis, 'setInterval');
    const clearSpy = vi.spyOn(globalThis, 'clearInterval');
    render(<Loader />);
    act(() => {
      vi.advanceTimersByTime(STEP_MS * 5);
    });
    // One interval created on mount and never cleared while mounted; the
    // regression cleared + recreated it on every tick.
    expect(setSpy).toHaveBeenCalledTimes(1);
    expect(clearSpy).not.toHaveBeenCalled();
  });

  it('shares one interval across concurrent instances and cleans up on unmount', () => {
    const setSpy = vi.spyOn(globalThis, 'setInterval');
    const clearSpy = vi.spyOn(globalThis, 'clearInterval');
    const a = render(<Loader />);
    const b = render(<Loader />);
    expect(setSpy).toHaveBeenCalledTimes(1);
    a.unmount();
    expect(clearSpy).not.toHaveBeenCalled();
    b.unmount();
    expect(clearSpy).toHaveBeenCalledTimes(1);
  });

  const glyphs = () => screen.getAllByRole('status').map((el) => el.querySelector('.font-mono')?.textContent);
  const tick = (steps: number, stepMs = STEP_MS) => act(() => { vi.advanceTimersByTime(stepMs * steps + 1); });

  it('ticks without rendering', () => {
    const onRender = vi.fn();
    render(<Profiler id="loader" onRender={onRender}><Loader /></Profiler>);
    onRender.mockClear();
    const first = glyph();
    tick(4);
    expect(glyph()).not.toBe(first);
    expect(onRender).not.toHaveBeenCalled();
  });

  it('keeps the frame it is on when it renders again', () => {
    const { rerender } = render(<Loader size={12} />);
    tick(3);
    const running = glyph();
    rerender(<Loader size={20} label="Working" />);
    expect(glyph()).toBe(running);
    expect(screen.getByRole('status')).toHaveAccessibleName('Working');
  });

  it('starts a later loader on the frame the others are on', () => {
    render(<Loader />);
    tick(3);
    render(<Loader />);
    const [first, second] = glyphs();
    expect(second).toBe(first);
    tick(2);
    const [firstNow, secondNow] = glyphs();
    expect(firstNow).not.toBe(first);
    expect(secondNow).toBe(firstNow);
  });

  it('joins the clock of its new speed at once', () => {
    const view = (speed: number) => <><Loader speed={1.6} /><Loader speed={speed} /></>;
    const { rerender } = render(view(0.8));
    tick(5);
    expect(glyphs()[1]).not.toBe(glyphs()[0]);
    rerender(view(1.6));
    expect(glyphs()[1]).toBe(glyphs()[0]);
    tick(2);
    expect(glyphs()[1]).toBe(glyphs()[0]);
  });

  it('slows down for reduced motion, and still turns', () => {
    vi.mocked(useMotionSafe).mockReturnValue(false);
    try {
      render(<Loader />);
      const first = glyph();
      tick(2);
      expect(glyph()).toBe(first);
      tick(1);
      expect(glyph()).not.toBe(first);
    } finally {
      vi.mocked(useMotionSafe).mockReturnValue(true);
    }
  });
});

it('lets content slower to render than a tick show in its place', async () => {
  const Slow = () => {
    busy(5);
    return <i />;
  };
  const View = lazy(() => Promise.resolve({
    default: () => <div data-testid="view">{Array.from({ length: 40 }, (_, i) => <Slow key={i} />)}</div>,
  }));
  render(<Suspense fallback={<Loader />}><View /></Suspense>);
  expect(await screen.findByTestId('view', undefined, { timeout: 3000 })).toBeInTheDocument();
});
