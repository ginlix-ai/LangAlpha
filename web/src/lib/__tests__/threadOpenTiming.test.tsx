import { act, render } from '@testing-library/react';
import { MemoryRouter, useNavigate, type NavigateFunction } from 'react-router';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { ThreadOpenClock } from '../ThreadOpenClock';
import { threadOpening, threadReplayed, threadShown } from '../threadOpenTiming';
import { useThreadOpenShown } from '@/pages/ChatAgent/components/chatView/useThreadOpenShown';

const reportThreadOpen = vi.hoisted(() => vi.fn());
vi.mock('@/pages/ChatAgent/utils/api', () => ({ reportThreadOpen }));

/** A replay of the thread, started and answered at once. */
const replayed = (threadId: string, rebuild: unknown) => threadReplayed(threadOpening(threadId), rebuild);

const A = 'b0000001-0000-4000-8000-000000000001';
const B = 'b0000002-0000-4000-8000-000000000002';

let go: NavigateFunction;
function Nav() {
  go = useNavigate();
  return null;
}
const app = (signedOut: boolean, at: string) => (
  <MemoryRouter initialEntries={[at]}>
    <ThreadOpenClock signedOut={signedOut} />
    <Nav />
  </MemoryRouter>
);

let now = 0;
let hidden = false;
const setHidden = (next: boolean) => {
  hidden = next;
  document.dispatchEvent(new Event('visibilitychange'));
};

beforeEach(() => {
  now = 400;
  hidden = false;
  vi.spyOn(performance, 'now').mockImplementation(() => now);
  vi.spyOn(document, 'hidden', 'get').mockImplementation(() => hidden);
});
afterEach(() => vi.restoreAllMocks());

describe('thread open timing', () => {
  it('counts a page that opens on a thread from the page load', () => {
    render(app(false, `/chat/t/${A}`));
    replayed(A, 'stale');
    now = 2100;

    expect(threadShown(A, true)).toEqual({ duration_ms: 2100, start: 'page_load', rebuild: 'stale' });
  });

  it('counts a thread opened inside the app from its navigation, once', () => {
    render(app(false, '/chat'));
    now = 5000;
    act(() => { void go(`/chat/t/${A}`); });
    replayed(A, 'none');
    now = 5600;

    expect(threadShown(A, true)).toEqual({ duration_ms: 600, start: 'in_app', rebuild: 'none' });
    replayed(A, 'none');
    expect(threadShown(A, true)).toBeNull();
  });

  it('starts a new clock after signing in on the thread address', () => {
    const { rerender } = render(app(true, `/chat/t/${A}`));
    now = 60_000;
    rerender(app(false, `/chat/t/${A}`));
    replayed(A, 'none');
    now = 60_800;

    expect(threadShown(A, true)).toEqual({ duration_ms: 800, start: 'in_app', rebuild: 'none' });
  });

  it.each([
    ['a server that asked for none', () => { replayed(A, undefined); return threadShown(A, true); }],
    ['a view still mounted, which replays nothing', () => { threadShown(A, true); replayed(A, 'none'); return threadShown(A, true); }],
    ['an empty thread', () => { replayed(A, 'none'); return threadShown(A, false); }],
    ['a thread left before it showed', () => {
      replayed(A, 'none');
      act(() => { void go(`/chat/t/${B}`); });
      return threadShown(A, true);
    }],
    ['a page hidden meanwhile', () => { replayed(A, 'none'); setHidden(true); setHidden(false); return threadShown(A, true); }],
  ])('reports nothing for %s', (_name, open) => {
    render(app(false, `/chat/t/${A}`));

    expect(open()).toBeNull();
  });

  it('drops a page load that was hidden before the clock mounted, not the opens after it', async () => {
    vi.resetModules();
    const fresh = await import('../threadOpenTiming');
    fresh.pageHidden();
    const first = fresh.firstRoute(`/chat/t/${A}`);
    fresh.routeStarted(first);
    fresh.threadReplayed(fresh.threadOpening(A), 'none');
    expect(fresh.threadShown(A, true)).toBeNull();

    fresh.routeStarted(fresh.nextRoute(`/chat/t/${B}`, first, false));
    fresh.threadReplayed(fresh.threadOpening(B), 'none');
    now += 300;
    expect(fresh.threadShown(B, true)).toEqual({ duration_ms: 300, start: 'in_app', rebuild: 'none' });
  });

  it("keeps a handle link's lookup in the wait", () => {
    render(app(false, '/chat'));
    now = 1000;
    act(() => { void go('/chat/t/launch-plan-4821'); });
    now = 3900;
    act(() => { void go(`/chat/t/${A}`, { replace: true }); });
    replayed(A, 'none');
    now = 4100;

    expect(threadShown(A, true)).toEqual({ duration_ms: 3100, start: 'in_app', rebuild: 'none' });
  });

  it('starts a new clock for a thread opened while a handle was looked up', () => {
    render(app(false, '/chat/t/launch-plan-4821'));
    now = 3000;
    act(() => { void go(`/chat/t/${B}`); });
    replayed(B, 'none');
    now = 3400;

    expect(threadShown(B, true)).toEqual({ duration_ms: 400, start: 'in_app', rebuild: 'none' });
  });

  it('takes no answer from a replay an earlier visit started', () => {
    // Opened in the app: a page load counts for nothing once a test above hid it.
    render(app(false, '/chat'));
    act(() => { void go(`/chat/t/${A}`); });
    const left = threadOpening(A);
    expect(left).not.toBeNull();
    act(() => { void go('/chat'); });
    act(() => { void go(`/chat/t/${A}`); });
    replayed(A, 'none');
    threadReplayed(left, 'stale');

    expect(threadShown(A, true)).toMatchObject({ rebuild: 'none' });
  });

  it("reports no reload that comes after a return from a subagent's page", async () => {
    function View({ loading }: { loading: boolean }) {
      useThreadOpenShown({ threadId: A, isActive: true, isLoadingHistory: loading, hasTranscript: true });
      return null;
    }
    const page = (loading: boolean) => (
      <MemoryRouter initialEntries={[`/chat/t/${A}/k7Xm2p`]}>
        <ThreadOpenClock signedOut={false} />
        <Nav />
        <View loading={loading} />
      </MemoryRouter>
    );
    const painted = () => act(() => new Promise((resolve) => { requestAnimationFrame(() => setTimeout(resolve, 5)); }));
    const { rerender } = render(page(false));
    await painted();
    act(() => { void go(`/chat/t/${A}`); });
    await painted();
    now = 90_000;
    rerender(page(true));
    replayed(A, 'none');
    rerender(page(false));
    await painted();

    expect(reportThreadOpen).not.toHaveBeenCalled();
  });
});
