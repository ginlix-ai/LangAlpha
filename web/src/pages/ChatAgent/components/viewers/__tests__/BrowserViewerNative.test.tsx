import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { act, fireEvent, render, screen } from '@testing-library/react';
import '@/i18n';
import type { BrowserPage } from '@/lib/desktop';
import { holdOverlay } from '@/lib/overlayLayer';
import { BrowserViewSession } from '../../filePanel/browserStream';
import { fakeNativeHost } from '../../filePanel/__tests__/fakeNativeHost';
import { BrowserViewer } from '../BrowserViewer';

const PAGE: BrowserPage = {
  url: 'https://example.com/a',
  tabs: [{ id: 't-1', url: 'https://example.com/a', active: true }],
  needsChrome: false,
};

let rect = { left: 10, top: 40, width: 600, height: 800 };
let stopWatching: (() => void) | null = null;
const settle = () => act(async () => { await Promise.resolve(); await Promise.resolve(); });

beforeEach(() => {
  rect = { left: 10, top: 40, width: 600, height: 800 };
  vi.spyOn(HTMLElement.prototype, 'getBoundingClientRect').mockImplementation(
    () => ({ ...rect, x: rect.left, y: rect.top, right: rect.left + rect.width, bottom: rect.top + rect.height, toJSON: () => ({}) }) as DOMRect,
  );
});

afterEach(() => {
  act(() => { stopWatching?.(); });
  stopWatching = null;
  vi.restoreAllMocks();
});

async function shownNatively(granted = true) {
  const view = new BrowserViewSession();
  const app = fakeNativeHost();
  const rendered = render(<BrowserViewer view={view} computerName={null} />);
  await act(async () => {
    stopWatching = view.watch({
      ask: async () => ({ state: 'running', url: 'https://view.example.com/b/tok', native: true }),
      control: async () => granted,
      fit: async () => ({ size: null, kept: false }),
      close: async () => null,
      navigate: async () => null,
      local: true,
      computer: 'computer-1',
      native: app.host,
    });
  });
  const push = (page: BrowserPage) => act(() => { app.push(page); });
  push(PAGE);
  return { view, push, shell: app.host, newTab: () => act(() => { app.newTab(); }), ...rendered };
}

describe('the browser view drawn natively by the desktop app', () => {
  it('leaves the stage empty and reports its bounds in the viewport', async () => {
    const { container, view, shell } = await shownNatively();
    expect(container.querySelector('canvas')).toBeNull();
    expect(shell.show).toHaveBeenLastCalledWith({ x: 10, y: 40, width: 600, height: 800 });
    await act(async () => { view.takeControl(); });
    expect(view.getSnapshot().control).toBe('held');
    // No field for keys: they go to the native page.
    expect(container.querySelector('textarea')).toBeNull();
  });

  it('follows the stage frame by frame as it moves or resizes, and sends nothing while it stays', async () => {
    const { shell } = await shownNatively();
    const calls = shell.show.mock.calls.length;
    // A few frames with the stage where it was send nothing.
    await new Promise((resolve) => setTimeout(resolve, 60));
    expect(shell.show.mock.calls.length).toBe(calls);
    // Moved by a transform: no resize, no scroll.
    rect = { left: 10, top: 20, width: 600, height: 820 };
    await vi.waitFor(() => expect(shell.show).toHaveBeenLastCalledWith({ x: 10, y: 20, width: 600, height: 820 }));
    rect = { left: 10, top: 20, width: 500, height: 820 };
    await vi.waitFor(() => expect(shell.show).toHaveBeenLastCalledWith({ x: 10, y: 20, width: 500, height: 820 }));
  });

  it('hides when it unmounts', async () => {
    const { unmount, shell } = await shownNatively();
    expect(shell.hide).not.toHaveBeenCalled();
    unmount();
    expect(shell.hide).toHaveBeenCalledTimes(1);
  });

  it('hides while the document is hidden and shows again on its return', async () => {
    const { shell } = await shownNatively();
    const hidden = vi.spyOn(document, 'hidden', 'get').mockReturnValue(true);
    act(() => { document.dispatchEvent(new Event('visibilitychange')); });
    expect(shell.hide).toHaveBeenCalledTimes(1);
    shell.show.mockClear();
    hidden.mockReturnValue(false);
    act(() => { document.dispatchEvent(new Event('visibilitychange')); });
    expect(shell.show).toHaveBeenCalledTimes(1);
  });

  it('hides once nobody watches, which ends native mode', async () => {
    const { shell } = await shownNatively();
    act(() => { stopWatching?.(); });
    stopWatching = null;
    expect(shell.hide).toHaveBeenCalledTimes(1);
  });

  it('shows the start page, not the native view, on a blank tab', async () => {
    const { push, shell } = await shownNatively();
    push({ ...PAGE, url: 'about:blank' });
    expect(shell.hide).toHaveBeenCalledTimes(1);
    expect(screen.getByRole('textbox', { name: 'Search or enter an address' })).toBeInTheDocument();
  });

  it('opens a tab on Cmd+T in the native page, which takes the keys itself', async () => {
    const { view, newTab } = await shownNatively();
    const open = vi.spyOn(view, 'openTab').mockResolvedValue(null);
    newTab();
    expect(open).toHaveBeenCalledTimes(1);
  });

  it('arms the next touch once the page is handed back, without placing it anew', async () => {
    const { view, shell } = await shownNatively();
    await act(async () => { view.takeControl(); });
    expect(shell.armTouch).not.toHaveBeenCalled();
    await act(async () => { view.releaseControl(); });
    expect(shell.armTouch).toHaveBeenCalledTimes(1);
    expect(shell.hide).not.toHaveBeenCalled();
  });

  it('offers Chrome on a Google sign-in', async () => {
    const { push, shell } = await shownNatively();
    expect(screen.queryByRole('button', { name: 'Open Chrome' })).toBeNull();
    push({ ...PAGE, url: 'https://accounts.google.com/signin', needsChrome: true });
    expect(screen.getByText('Google signs in only in Chrome.')).toBeInTheDocument();
    await act(async () => { fireEvent.click(screen.getByRole('button', { name: 'Open Chrome' })); });
    expect(shell.openChromeSignin).toHaveBeenCalledTimes(1);
    push({ ...PAGE, url: 'https://accounts.google.com/signin', needsChrome: true, chromeSignin: 'open' });
    expect(screen.getByText(/Sign in in the Chrome window/)).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Open Chrome' })).toBeNull();
    // Signed in, the tab goes on and the strip goes with the sign-in page.
    push({ ...PAGE, url: 'https://mail.google.com/', chromeSignin: null });
    expect(screen.queryByText(/Chrome/)).toBeNull();
  });

  it('says so on a Mac with no Chrome to sign in with', async () => {
    const { push, shell } = await shownNatively();
    shell.openChromeSignin.mockResolvedValueOnce({ ok: false, reason: 'no_chrome' });
    push({ ...PAGE, url: 'https://accounts.google.com/signin', needsChrome: true });
    await act(async () => { fireEvent.click(screen.getByRole('button', { name: 'Open Chrome' })); });
    expect(screen.getByText(/this Mac has no Chrome/)).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Open Chrome' })).toBeNull();
  });

  it('shows the closed browser once the app\'s tabs all close', async () => {
    const view = new BrowserViewSession();
    const app = fakeNativeHost();
    const answers = [{ state: 'running' as const, url: 'https://view.example.com/b/tok', native: true }, { state: 'idle' as const }];
    render(<BrowserViewer view={view} computerName={null} />);
    await act(async () => {
      stopWatching = view.watch({
        ask: async () => answers.shift() ?? { state: 'idle' },
        control: async () => true,
        fit: async () => ({ size: null, kept: false }),
        close: async () => null,
        navigate: async () => null,
        local: true,
        computer: 'computer-1',
        native: app.host,
      });
    });
    act(() => { app.push(PAGE); });
    expect(app.host.show).toHaveBeenCalled();
    await act(async () => { app.push({ ...PAGE, url: null, tabs: [] }); });
    expect(view.getSnapshot()).toMatchObject({ phase: 'idle', native: null });
    expect(app.host.hide).toHaveBeenCalledTimes(1);
    expect(screen.getByRole('textbox', { name: 'Search or enter an address' })).toBeInTheDocument();
  });

  it('covers the view while an overlay is over it, keeps the still until it is back, and not after it hides', async () => {
    let uncovered: (still: string | null) => void = () => {};
    const { unmount, shell, container } = await shownNatively();
    shell.cover.mockImplementation(async (on) => (on ? 'data:image/jpeg;base64,AA' : new Promise((resolve) => { uncovered = resolve; })));
    const release = holdOverlay(null);
    await settle();
    expect(shell.cover).toHaveBeenLastCalledWith(true);
    expect(container.querySelector('img')).not.toBeNull();
    release();
    await settle();
    expect(shell.cover).toHaveBeenLastCalledWith(false);
    // Until the view is back, the still stands where it was.
    expect(container.querySelector('img')).not.toBeNull();
    await act(async () => { uncovered(null); });
    expect(container.querySelector('img')).toBeNull();
    const again = holdOverlay(null);
    await settle();
    shell.cover.mockClear();
    unmount();
    expect(shell.cover).toHaveBeenLastCalledWith(false);
    shell.cover.mockClear();
    again();
    await settle();
    expect(shell.cover).not.toHaveBeenCalled();
  });
});
