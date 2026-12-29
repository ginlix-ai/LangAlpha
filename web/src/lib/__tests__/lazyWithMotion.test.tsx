import { Component, Suspense, useEffect, useState, type ReactNode } from 'react';
import { describe, expect, it, vi } from 'vitest';
import { act, render, screen } from '@testing-library/react';
import { lazyView, lazyWithMotion, preloadableLazy } from '../lazyWithMotion';

/** Holds the thread, as rendering a large part of a page does. */
function busy(ms: number) {
  for (const end = performance.now() + ms; performance.now() < end;);
}

const Page = () => <span>page</span>;

function mount(Component: React.ComponentType) {
  return render(
    <Suspense fallback={<span>fallback</span>}>
      <Component />
    </Suspense>,
  );
}

describe.each([
  ['lazyWithMotion', lazyWithMotion],
  ['preloadableLazy', preloadableLazy],
] as const)('%s', (_name, lazyLoad) => {
  it('suspends on a first render nothing loaded ahead', async () => {
    const Lazy = lazyLoad(() => Promise.resolve({ default: Page }));
    mount(Lazy);
    expect(screen.getByText('fallback')).toBeInTheDocument();
    expect(await screen.findByText('page')).toBeInTheDocument();
  });

  it('renders at once, with no fallback, once preloaded', async () => {
    const load = vi.fn(() => Promise.resolve({ default: Page }));
    const Lazy = lazyLoad(load);
    await expect(Lazy.preload()).resolves.toBe(true);
    act(() => {
      mount(Lazy);
    });
    expect(screen.queryByText('fallback')).toBeNull();
    expect(screen.getByText('page')).toBeInTheDocument();
    // The preload's load is the mount's: the chunk is asked for once.
    expect(load).toHaveBeenCalledTimes(1);
  });

  it('loads again after a preload that failed', async () => {
    const load = vi
      .fn<() => Promise<{ default: typeof Page }>>()
      .mockRejectedValueOnce(new Error('chunk gone'))
      .mockResolvedValue({ default: Page });
    const Lazy = lazyLoad(load);
    await expect(Lazy.preload()).resolves.toBe(false);
    mount(Lazy);
    expect(await screen.findByText('page')).toBeInTheDocument();
    expect(load).toHaveBeenCalledTimes(2);
  });
});

describe('lazyView', () => {
  const Loading = () => <span>loading</span>;

  it('shows its loading view until the chunk is in, and none from then on', async () => {
    const load = vi.fn(() => Promise.resolve({ default: Page }));
    const View = lazyView(load, Loading);
    const { unmount } = mount(View);
    expect(screen.getByText('loading')).toBeInTheDocument();
    expect(await screen.findByText('page')).toBeInTheDocument();
    unmount();
    mount(View);
    expect(screen.getByText('page')).toBeInTheDocument();
    expect(load).toHaveBeenCalledTimes(1);
  });

  it.each([['', 0], [', also when its chunk failed at first', 1]])('shows while something beside it updates faster than it renders%s', async (_, failures) => {
    const Slow = () => {
      busy(5);
      return <i />;
    };
    let left = failures;
    const View = lazyView(() => (left-- > 0 ? Promise.reject(new Error('chunk gone')) : Promise.resolve({
      default: () => <div data-testid="view">{Array.from({ length: 40 }, (_, i) => <Slow key={i} />)}</div>,
    })));
    const Stream = () => {
      const [n, setN] = useState(0);
      useEffect(() => {
        const timer = setInterval(() => setN((x) => x + 1), 30);
        return () => clearInterval(timer);
      }, []);
      return <p>{n}</p>;
    };
    render(<><Stream /><Suspense fallback={null}><View /></Suspense></>);
    expect(await screen.findByTestId('view', undefined, { timeout: 3000 })).toBeInTheDocument();
  });

  it('loads again when the chunk failed, and hands a second failure to the error boundary', async () => {
    const load = vi
      .fn<() => Promise<{ default: typeof Page }>>()
      .mockRejectedValueOnce(new Error('chunk gone'))
      .mockResolvedValueOnce({ default: Page });
    mount(lazyView(load));
    expect(await screen.findByText('page')).toBeInTheDocument();
    expect(load).toHaveBeenCalledTimes(2);

    const quiet = vi.spyOn(console, 'error').mockImplementation(() => {});
    class Boundary extends Component<{ children: ReactNode }> {
      override state = { failed: false };
      static getDerivedStateFromError() { return { failed: true }; }
      override render() { return this.state.failed ? <span>failed</span> : this.props.children; }
    }
    const Gone = lazyView(() => Promise.reject<{ default: typeof Page }>(new Error('chunk gone')));
    render(<Boundary><Suspense fallback={null}><Gone /></Suspense></Boundary>);
    expect(await screen.findByText('failed')).toBeInTheDocument();
    quiet.mockRestore();
  });
});
