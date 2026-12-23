import { act, renderHook } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { useAppBridge, useLastSaved } from '../useAppBridge';

const { callMcpAppTool, readMcpAppResource } = vi.hoisted(() => ({ callMcpAppTool: vi.fn(), readMcpAppResource: vi.fn() }));
vi.mock('../../../utils/api/mcpApps', () => ({ callMcpAppTool, readMcpAppResource }));
const { userActedInFrame } = vi.hoisted(() => ({ userActedInFrame: vi.fn() }));
vi.mock('../../viewers/html/frameActivation', () => ({ userActedInFrame, watchFrameActivation: vi.fn() }));

const posted: Record<string, unknown>[] = [];
const page = { postMessage: (m: Record<string, unknown>) => posted.push(m) } as unknown as Window;
const iframeRef = { current: { contentWindow: page, getAttribute: () => 'srcdoc' } as unknown as HTMLIFrameElement };
const source = { workspaceId: 'ws', server: 'draw', tool: 'view', connector: 'c1' };
const active = { isActive: true };
let focused: Element | null = null;

function mount(over: Partial<Parameters<typeof useAppBridge>[0]> = {}) {
  const options = {
    iframeRef, source, storageId: 's', tools: ['save'],
    call: { id: 'v1', uri: 'ui://draw/view', connector: 'c1', arguments: { a: 1 }, result: { content: [] } },
    hostContext: { theme: 'light' }, mode: 'inline' as const, onMode: vi.fn(), onHeight: vi.fn(), onHeldLink: vi.fn(),
    onMessage: vi.fn(() => true), onLeft: vi.fn(), ...over,
  };
  return { options, ...renderHook((props) => useAppBridge(props), { initialProps: options }) };
}

const say = (data: Record<string, unknown>, source: Window = page) => act(async () => {
  window.dispatchEvent(new MessageEvent('message', { data: { jsonrpc: '2.0', ...data }, source }));
});

beforeEach(() => {
  posted.length = 0;
  callMcpAppTool.mockReset();
  active.isActive = true;
  userActedInFrame.mockReturnValue(true);
  vi.spyOn(document, 'activeElement', 'get').mockImplementation(() => focused);
  focused = iframeRef.current;
  Object.defineProperty(navigator, 'userActivation', { configurable: true, value: active });
});
afterEach(() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
});

describe('the chat side of a connector page', () => {
  it('sends the call only once the page has had time to listen', async () => {
    vi.useFakeTimers();
    mount();
    await say({ method: 'ui/notifications/initialized' });
    expect(posted).toEqual([]);
    vi.runAllTimers();
    expect(posted.map((m) => m.method)).toEqual(['ui/notifications/tool-input', 'ui/notifications/tool-result']);
    expect(posted[0].params).toEqual({ arguments: { a: 1 } });
  });

  it('passes what one copy of a page keeps to the other, once that has loaded', async () => {
    const got: unknown[] = [];
    const other = { postMessage: (m: unknown) => got.push(m) } as unknown as Window;
    const { result } = mount({ iframeRef: { current: { contentWindow: other, getAttribute: () => 'srcdoc' } as unknown as HTMLIFrameElement } });
    mount();
    const write = (key: string) => ({ type: 'widget:storage', key, value: '1' });
    await say(write('early'));
    expect(got).toEqual([]);
    act(() => result.current.onLoad());
    await say(write('late'));
    expect(got).toEqual(['early', 'late'].map((key) => ({ type: 'widget:storageSync', write: { key, value: '1' } })));
    expect(posted).toEqual([]);
  });

  it('answers only its own frame', async () => {
    mount();
    await say({ id: 1, method: 'ping' }, window);
    expect(posted).toEqual([]);
    await say({ id: 1, method: 'ping' });
    expect(posted).toEqual([{ jsonrpc: '2.0', id: 1, result: {} }]);
  });

  it('says when the page is ready, whether or not it ever reports a size', async () => {
    const { result } = mount();
    expect(result.current.ready).toBe(false);
    await say({ method: 'ui/notifications/initialized' });
    expect(result.current.ready).toBe(true);
  });

  it('calls a tool its server opened to pages, and no other', async () => {
    mount();
    callMcpAppTool.mockResolvedValueOnce({ content: ['ok'] });
    await say({ id: 2, method: 'tools/call', params: { name: 'save', arguments: { x: 1 } } });
    expect(callMcpAppTool).toHaveBeenCalledWith(source, 'save', { x: 1 });
    await say({ id: 3, method: 'tools/call', params: { name: 'model_only' } });
    expect(callMcpAppTool).toHaveBeenCalledTimes(1);
    callMcpAppTool.mockRejectedValueOnce({ response: { data: { detail: 'draw is switched off' } } });
    await say({ id: 4, method: 'tools/call', params: { name: 'save' } });
    expect(posted).toEqual([
      { jsonrpc: '2.0', id: 2, result: { content: ['ok'] } },
      { jsonrpc: '2.0', id: 3, error: { code: -32000, message: 'model_only is not open to this page' } },
      { jsonrpc: '2.0', id: 4, error: { code: -32000, message: 'draw is switched off' } },
    ]);
  });

  it('opens a link on a click, holds one with none behind it, and refuses another scheme', async () => {
    const open = vi.spyOn(window, 'open').mockReturnValue(null);
    const { options } = mount();
    await say({ id: 4, method: 'ui/open-link', params: { url: 'https://a.com/' } });
    expect(open).toHaveBeenCalledWith('https://a.com/', '_blank', 'noopener,noreferrer');
    active.isActive = false;
    await say({ id: 5, method: 'ui/open-link', params: { url: 'https://b.com/' } });
    expect(options.onHeldLink).toHaveBeenCalledWith('https://b.com/');
    await say({ id: 6, method: 'ui/open-link', params: { url: 'javascript:alert(1)' } });
    expect(open).toHaveBeenCalledTimes(1);
    expect(posted.at(-1)).toMatchObject({ id: 6, error: {} });
  });

  it('goes full screen for a click, not by itself', async () => {
    const { options } = mount();
    active.isActive = false;
    await say({ id: 7, method: 'ui/request-display-mode', params: { mode: 'fullscreen' } });
    expect(options.onMode).not.toHaveBeenCalled();
    expect(posted.at(-1)).toMatchObject({ result: { mode: 'inline' } });
    active.isActive = true;
    focused = document.body;
    await say({ id: 80, method: 'ui/request-display-mode', params: { mode: 'fullscreen' } });
    expect(options.onMode).not.toHaveBeenCalled();
    focused = iframeRef.current;
    await say({ id: 8, method: 'ui/request-display-mode', params: { mode: 'fullscreen' } });
    expect(options.onMode).toHaveBeenCalledWith('fullscreen');
  });

  it('answers nothing once another document is in the frame, told of it or not', async () => {
    const told = mount();
    await say({ id: 90, method: 'ping' });
    await act(async () => {
      window.dispatchEvent(new MessageEvent('message', { data: { type: 'mcp-app:left' }, source: page }));
    });
    posted.length = 0;
    await say({ id: 91, method: 'tools/call', params: { name: 'save' } });
    expect(told.options.onLeft).toHaveBeenCalledTimes(1);
    expect(callMcpAppTool).not.toHaveBeenCalled();
    expect(posted).toEqual([]);
    told.unmount();

    // Nor is a call that settles after its page has gone.
    let settle!: (v: unknown) => void;
    callMcpAppTool.mockReturnValueOnce(new Promise((resolve) => { settle = resolve; }));
    const late = mount();
    await say({ id: 93, method: 'tools/call', params: { name: 'save' } });
    late.result.current.onLoad();
    late.result.current.onLoad();
    await act(async () => settle({ content: [] }));
    expect(posted).toEqual([]);
    late.unmount();

    const silent = mount();
    silent.result.current.onLoad();
    expect(silent.options.onLeft).not.toHaveBeenCalled();
    silent.result.current.onLoad();
    expect(silent.options.onLeft).toHaveBeenCalledTimes(1);
    await say({ id: 92, method: 'ping' });
    expect(posted).toEqual([]);
  });

  it('takes a note for the agent only where a message can carry it', async () => {
    mount();
    await say({ id: 9, method: 'ui/update-model-context', params: { content: [] } });
    expect(posted.at(-1)).toMatchObject({ error: { code: -32601 } });
    const onContext = vi.fn();
    mount({ onContext });
    await say({ id: 10, method: 'ui/update-model-context', params: { content: [] } });
    expect(onContext).toHaveBeenCalledWith({ content: [] });
  });

  it('sends a page message for a click in it, drafts a later one, and refuses one from a page nobody is in', async () => {
    const { options } = mount();
    const message = { role: 'user', content: [{ type: 'text', text: 'Compare them' }] };
    await say({ id: 11, method: 'ui/message', params: message });
    userActedInFrame.mockReturnValue(false);
    await say({ id: 12, method: 'ui/message', params: message });
    expect(vi.mocked(options.onMessage).mock.calls).toEqual([['Compare them', true], ['Compare them', false]]);
    expect(posted.map((m) => m.result)).toEqual([{}, {}]);
    await say({ id: 13, method: 'ui/message', params: { role: 'user', content: [] } });
    vi.mocked(options.onMessage).mockReturnValueOnce(false);
    await say({ id: 14, method: 'ui/message', params: message });
    expect(posted.slice(2)).toMatchObject([{ id: 13, error: {} }, { id: 14, error: { message: 'Message sending denied' } }]);
    vi.mocked(options.onMessage).mockClear();
    focused = document.body;
    await say({ id: 16, method: 'ui/message', params: message });
    expect(options.onMessage).not.toHaveBeenCalled();
    expect(posted.at(-1)).toMatchObject({ id: 16, error: { message: 'Message sending denied' } });
  });

  it('reads a resource of the page\'s own server', async () => {
    mount();
    readMcpAppResource.mockResolvedValueOnce({ contents: [] });
    await say({ id: 15, method: 'resources/read', params: { uri: 'draw://palette' } });
    expect(readMcpAppResource).toHaveBeenCalledWith(source, 'draw://palette');
    expect(posted).toEqual([{ jsonrpc: '2.0', id: 15, result: { contents: [] } }]);
  });

  it('tells the page of a change to where it is shown', async () => {
    const { options, rerender } = mount();
    const changes = () => posted.filter((m) => m.method === 'ui/notifications/host-context-changed').map((m) => m.params);
    await say({ id: 1, method: 'ui/initialize' });
    // Before the page is ready it is told nothing, and once it is, what it missed.
    rerender({ ...options, hostContext: { theme: 'dark' } });
    expect(changes()).toEqual([]);
    await say({ method: 'ui/notifications/initialized' });
    expect(changes()).toEqual([{ theme: 'dark', displayMode: 'inline' }]);
    rerender({ ...options, hostContext: { theme: 'dark' }, mode: 'fullscreen' as never });
    expect(changes().at(-1)).toEqual({ theme: 'dark', displayMode: 'fullscreen' });
    expect(changes()).toHaveLength(2);
  });

  describe('when the card goes', () => {
    afterEach(() => { delete (Element.prototype as { moveBefore?: unknown }).moveBefore; });

    function mountFramed() {
      const frame = document.createElement('iframe');
      document.body.append(frame);
      const view = mount({ iframeRef: { current: frame } });
      const inner = frame.contentWindow!;
      vi.spyOn(inner, 'postMessage').mockImplementation(((m: Record<string, unknown>) => { posted.push(m); }) as never);
      return { ...view, frame, inner };
    }

    it('lets the page finish what it is saving, and ends it at its answer', async () => {
      Object.defineProperty(Element.prototype, 'moveBefore', { configurable: true, value: Element.prototype.insertBefore });
      const { frame, inner, unmount } = mountFramed();
      await say({ method: 'ui/notifications/initialized' }, inner);
      unmount();
      const bye = posted.find((m) => m.method === 'ui/resource-teardown')!;
      expect(frame.isConnected).toBe(true);
      callMcpAppTool.mockResolvedValueOnce({ content: ['saved'] });
      await say({ id: 20, method: 'tools/call', params: { name: 'save' } }, inner);
      expect(posted.at(-1)).toEqual({ jsonrpc: '2.0', id: 20, result: { content: ['saved'] } });
      await say({ id: bye.id, result: {} }, inner);
      expect(frame.isConnected).toBe(false);
      const heard = posted.length;
      await say({ id: 21, method: 'ping' }, inner);
      expect(posted).toHaveLength(heard);
    });

    it('does not wait for a page that never answers, nor hold one that was never ready', async () => {
      Object.defineProperty(Element.prototype, 'moveBefore', { configurable: true, value: Element.prototype.insertBefore });
      const cold = mountFramed();
      cold.unmount();
      expect(posted).toEqual([]);
      vi.useFakeTimers();
      const { frame, inner, unmount } = mountFramed();
      await say({ method: 'ui/notifications/initialized' }, inner);
      unmount();
      expect(frame.isConnected).toBe(true);
      vi.runAllTimers();
      expect(frame.isConnected).toBe(false);
      // Told to go inside the wait for its handlers, it is not handed the call after.
      expect(posted.map((m) => m.method)).toEqual(['ui/resource-teardown']);
    });

    it('holds the same showing back until its last page has saved', async () => {
      Object.defineProperty(Element.prototype, 'moveBefore', { configurable: true, value: Element.prototype.insertBefore });
      const { inner, unmount } = mountFramed();
      await say({ method: 'ui/notifications/initialized' }, inner);
      unmount();
      const back = renderHook(() => useLastSaved('s'));
      const other = renderHook(() => useLastSaved('another'));
      await act(async () => {});
      expect([back.result.current, other.result.current]).toEqual([false, true]);
      await say({ id: 'teardown', result: {} }, inner);
      expect(back.result.current).toBe(true);
    });

    it('waits for both of two copies that go one after the other', async () => {
      Object.defineProperty(Element.prototype, 'moveBefore', { configurable: true, value: Element.prototype.insertBefore });
      const [first, second] = [mountFramed(), mountFramed()];
      await say({ method: 'ui/notifications/initialized' }, first.inner);
      await say({ method: 'ui/notifications/initialized' }, second.inner);
      first.unmount();
      second.unmount();
      const back = renderHook(() => useLastSaved('s'));
      await say({ id: 'teardown', result: {} }, second.inner);
      expect(back.result.current).toBe(false);
      await say({ id: 'teardown', result: {} }, first.inner);
      expect(back.result.current).toBe(true);
    });
  });
});
