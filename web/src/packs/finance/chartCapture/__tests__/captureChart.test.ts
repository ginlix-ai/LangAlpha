import { afterEach, beforeEach, describe, expect, it, onTestFinished, vi, type Mock, type MockInstance } from 'vitest';
import { api } from '@/api/client';
import { PANEL_CAPTURE_MS } from '../../marketLayouts/panelTiming';
import { captureChart, listenForCapture } from '../captureChart';

const paint = vi.hoisted(() => vi.fn());
vi.mock('html2canvas', () => ({ default: paint }));

it('finishes processing another tab’s request without sending a capture', async () => {
  const root = document.body.appendChild(document.createElement('div'));
  const added = vi.spyOn(window, 'addEventListener');
  const post = vi.spyOn(api, 'post').mockResolvedValue({ data: null, status: 204, statusText: 'No Content', headers: {} });
  const stop = listenForCapture('here', root);
  try {
    // dispatchEvent returns before an async listener finishes. Await it directly.
    const handler = added.mock.calls.find(([name]) => name === 'finance.layout_capture')![1] as EventListener;
    await handler(new CustomEvent('finance.layout_capture', {
      detail: { view_id: 'elsewhere', request_id: 'capture-id' },
    }));
    expect(post).not.toHaveBeenCalled();
  } finally {
    stop();
    root.remove();
    post.mockRestore();
    added.mockRestore();
  }
});

describe('a panel in the picture', () => {
  let painted: () => void;
  let paintFailed: (error: Error) => void;
  let root: HTMLElement;
  let drawImage: Mock;
  let pixels: number[];
  let width: number;
  let ask: MockInstance<Window['postMessage']>;
  let post: MockInstance<typeof api.post>;
  const answer = () => window.dispatchEvent(new MessageEvent('message', {
    source: root.querySelector('iframe')!.contentWindow, origin: 'null',
    data: { id: ask.mock.lastCall![0].id, png: 'data:image/png;base64,panel' },
  }));
  const MISSING = 'report\nPanel unavailable: Monthly returns';

  function addPanel(title = 'Monthly returns') {
    const frame = root.appendChild(document.createElement('iframe'));
    frame.className = 'market-panel-frame';
    frame.title = title;
    ask = vi.spyOn(frame.contentWindow!, 'postMessage').mockImplementation(() => {});
  }
  function askFromServer() {
    onTestFinished(listenForCapture('here', root));
    window.dispatchEvent(new CustomEvent('finance.layout_capture', { detail: { view_id: 'here', request_id: 'capture-id' } }));
  }
  const expectSentWithoutPanel = () => expect(post).toHaveBeenCalledWith(expect.stringContaining('capture-id'), {
    png: 'data:image/png;base64,page', report: expect.stringContaining('Panel unavailable: Monthly returns'),
  });

  beforeEach(() => {
    vi.useFakeTimers();
    vi.stubGlobal('Image', class {
      onload?: () => void;
      naturalWidth = width;
      naturalHeight = 0;
      set src(_: string) { queueMicrotask(() => this.onload?.()); }
    });
    width = 0;
    drawImage = vi.fn();
    pixels = [0, 0, 0, 255, 9, 9, 9, 255];
    const context = { resetTransform() {}, scale() {}, translate() {}, save() {}, restore() {}, drawImage, getImageData: () => ({ data: pixels }) };
    const canvas = { getContext: () => context, toDataURL: () => 'data:image/png;base64,page' };
    paint.mockImplementation(() => new Promise((resolve, reject) => {
      painted = () => resolve(canvas);
      paintFailed = reject;
    }));
    root = document.body.appendChild(document.createElement('div'));
    root.getBoundingClientRect = () => new DOMRect(0, 0, 100, 100);
    addPanel();
    post = vi.spyOn(api, 'post').mockResolvedValue({ data: null, status: 204, statusText: 'No Content', headers: {} });
  });
  afterEach(() => {
    root.remove();
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
    vi.useRealTimers();
  });

  it('is asked with the page, and has its full time once a slow page is painted', async () => {
    const capture = captureChart(root, () => 'report');
    await vi.advanceTimersByTimeAsync(10_000);
    expect(ask).toHaveBeenCalledOnce();
    painted();
    await vi.advanceTimersByTimeAsync(PANEL_CAPTURE_MS - 1);
    answer();
    expect((await capture).report).toBe('report');
    expect(drawImage).toHaveBeenCalledOnce();
    expect(vi.getTimerCount()).toBe(0);
  });

  it('is left out when it stays silent', async () => {
    const capture = captureChart(root, () => 'report');
    await vi.advanceTimersByTimeAsync(100);
    painted();
    await vi.advanceTimersByTimeAsync(PANEL_CAPTURE_MS);
    expect((await capture).report).toBe(MISSING);
  });

  it('that answered during the paint leaves no clock running', async () => {
    const capture = captureChart(root, () => 'report');
    await vi.advanceTimersByTimeAsync(100);
    answer();
    painted();
    expect((await capture).report).toBe('report');
    expect(drawImage).toHaveBeenCalledOnce();
    expect(vi.getTimerCount()).toBe(0);
  });

  it('is no longer listened for once the paint fails', async () => {
    const removed = vi.spyOn(window, 'removeEventListener');
    const capture = expect(captureChart(root, () => 'report')).rejects.toThrow('No picture');
    await vi.advanceTimersByTimeAsync(100);
    paintFailed(new Error('No picture'));
    await capture;
    expect(removed).toHaveBeenCalledWith('message', expect.any(Function));
    expect(vi.getTimerCount()).toBe(0);
  });

  it('does not cost the server its picture when it stays silent after a slow paint', async () => {
    askFromServer();
    await vi.advanceTimersByTimeAsync(6500);
    painted();
    await vi.advanceTimersByTimeAsync(500);
    expectSentWithoutPanel();
  });

  it('that answers just after a late paint is still in the server\'s picture', async () => {
    askFromServer();
    await vi.advanceTimersByTimeAsync(6500);
    painted();
    await vi.advanceTimersByTimeAsync(200);
    answer();
    await vi.advanceTimersByTimeAsync(0);
    expect(drawImage).toHaveBeenCalledOnce();
  });

  it('does not hold up a picture that has to be taken again', async () => {
    const header = document.createElement('header');
    header.getBoundingClientRect = () => new DOMRect(0, 0, 100, 10);
    root.appendChild(document.createElement('div')).className = 'layout-pane';
    root.querySelector('.layout-pane')!.append(header);
    askFromServer();
    await vi.advanceTimersByTimeAsync(3000);
    pixels = [0, 0, 0, 0, 0, 0, 0, 0];
    painted();
    await vi.advanceTimersByTimeAsync(200);
    expect(ask).toHaveBeenCalledTimes(2);
    pixels = [0, 0, 0, 255, 9, 9, 9, 255];
    await vi.advanceTimersByTimeAsync(3300);
    painted();
    await vi.advanceTimersByTimeAsync(500);
    expectSentWithoutPanel();
  });

  it('replaced during the paint starts the picture over at once, with the same limit', async () => {
    addPanel('Similar periods');
    askFromServer();
    await vi.advanceTimersByTimeAsync(3000);
    root.querySelector('iframe')!.remove();
    addPanel();
    painted();
    await vi.advanceTimersByTimeAsync(200);
    expect(ask).toHaveBeenCalledOnce();
    await vi.advanceTimersByTimeAsync(3300);
    painted();
    await vi.advanceTimersByTimeAsync(500);
    expectSentWithoutPanel();
  });

  it('resized during the paint starts the picture over at once, beside a silent one', async () => {
    const silent = root.querySelector('iframe')!;
    addPanel('Similar periods');
    root.append(silent);
    askFromServer();
    await vi.advanceTimersByTimeAsync(1000);
    width = 50;
    answer();
    await vi.advanceTimersByTimeAsync(2500);
    painted();
    await vi.advanceTimersByTimeAsync(200);
    expect(ask).toHaveBeenCalledTimes(2);
    width = 0;
    answer();
    await vi.advanceTimersByTimeAsync(1800);
    painted();
    await vi.advanceTimersByTimeAsync(600);
    expectSentWithoutPanel();
    expect(drawImage).toHaveBeenCalledOnce();
  });

  it('resized after the paint starts the picture over, once', async () => {
    const capture = expect(captureChart(root, () => 'report')).rejects.toThrow('resized during capture');
    width = 50;
    for (const asks of [1, 2]) {
      await vi.advanceTimersByTimeAsync(100);
      expect(ask).toHaveBeenCalledTimes(asks);
      painted();
      await vi.advanceTimersByTimeAsync(500);
      answer();
    }
    await capture;
    expect(ask).toHaveBeenCalledTimes(2);
    expect(drawImage).not.toHaveBeenCalled();
  });
});
