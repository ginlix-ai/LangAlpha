import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { render, screen, fireEvent, act, cleanup } from '@testing-library/react';
import '@testing-library/jest-dom';

import InlineWidget, { resetInlineWidgetHeightCache } from '../../InlineWidget';
import { WIDGET_SANDBOX, SERVED_HTML_PERMISSIONS } from '../sandbox';

// A prompt call or zoom is answered only after the user acted in the frame,
// which jsdom cannot produce; each test that posts one acts first.
const acted = vi.hoisted(() => ({ current: true }));
// When a refused call may be tried again, or null for no hint.
const retryAt = vi.hoisted(() => ({ current: null as number | null }));
vi.mock('../frameActivation', () => ({
  userActedInFrame: () => acted.current,
  retryAfterRefusal: () => retryAt.current,
  watchFrameActivation: () => {},
}));

// The height cache outlives unmounts by design — isolate every test from it.
beforeEach(() => {
  resetInlineWidgetHeightCache();
  acted.current = true;
  retryAt.current = null;
  localStorage.clear();
});

vi.mock('react-i18next', () => ({
  useTranslation: () => ({ t: (key: string) => key }),
}));

vi.mock('@/components/ui/use-toast', () => ({
  toast: vi.fn(),
}));

/** Dispatch a postMessage as if it came from the widget iframe's contentWindow. */
function postFromIframe(iframe: HTMLIFrameElement, data: unknown) {
  act(() => {
    window.dispatchEvent(new MessageEvent('message', { data, source: iframe.contentWindow }));
  });
}

describe('InlineWidget — sandbox bridge regressions', () => {
  beforeEach(() => {
    vi.stubGlobal('open', vi.fn(() => ({ print: vi.fn(), addEventListener: vi.fn() })));
    vi.stubGlobal('URL', { ...URL, createObjectURL: vi.fn(() => 'blob:x'), revokeObjectURL: vi.fn() });
  });

  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it('grows the iframe height on widget:resize', () => {
    const { container } = render(<InlineWidget base={null} html="<div>hi</div>" />);
    const iframe = container.querySelector('iframe.inline-widget-frame') as HTMLIFrameElement;
    // Before any resize, height is the 150px placeholder and opacity 0,
    // with the loading glyph shown in the reserved box.
    expect(iframe.style.height).toBe('150px');
    expect(container.querySelector('.inline-widget-loading')).toBeTruthy();
    postFromIframe(iframe, { type: 'widget:resize', height: 420 });
    expect(iframe.style.height).toBe('420px');
    expect(iframe.style.opacity).toBe('1');
    expect(container.querySelector('.inline-widget-loading')).toBeNull();
  });

  it('reserves the last known height when the same widget remounts', () => {
    const first = render(<InlineWidget base={null} html="<div>hi</div>" />);
    const iframe = first.container.querySelector('iframe.inline-widget-frame') as HTMLIFrameElement;
    postFromIframe(iframe, { type: 'widget:resize', height: 420 });
    first.unmount();

    // Re-open (e.g. thread revisit): box is reserved at the cached height and
    // visible immediately, but the loading glyph stays until the new document
    // actually reports.
    const second = render(<InlineWidget base={null} html="<div>hi</div>" />);
    const iframe2 = second.container.querySelector('iframe.inline-widget-frame') as HTMLIFrameElement;
    expect(iframe2.style.height).toBe('420px');
    expect(iframe2.style.opacity).toBe('1');
    expect(second.container.querySelector('.inline-widget-loading')).toBeTruthy();
    postFromIframe(iframe2, { type: 'widget:resize', height: 430 });
    expect(iframe2.style.height).toBe('430px');
    expect(second.container.querySelector('.inline-widget-loading')).toBeNull();
  });

  it('does not share cached heights across different widget content', () => {
    const first = render(<InlineWidget base={null} html="<div>hi</div>" />);
    const iframe = first.container.querySelector('iframe.inline-widget-frame') as HTMLIFrameElement;
    postFromIframe(iframe, { type: 'widget:resize', height: 420 });
    first.unmount();

    const other = render(<InlineWidget base={null} html="<div>other content</div>" />);
    const iframe2 = other.container.querySelector('iframe.inline-widget-frame') as HTMLIFrameElement;
    expect(iframe2.style.height).toBe('150px');
    expect(iframe2.style.opacity).toBe('0');
  });

  it('calls onSendPrompt on widget:sendPrompt', () => {
    const onSendPrompt = vi.fn();
    const { container } = render(<InlineWidget base={null} html="<div>hi</div>" prompts={{ sendPrompt: onSendPrompt }} />);
    const iframe = container.querySelector('iframe.inline-widget-frame') as HTMLIFrameElement;
    postFromIframe(iframe, { type: 'widget:sendPrompt', text: '  fix it  ' });
    // A call with no data still names its widget: the content key stands in for the id.
    expect(onSendPrompt).toHaveBeenCalledWith('fix it', {
      data: undefined, widgetId: expect.stringMatching(/^content:/), title: undefined,
    });
  });

  it('answers a prompt call only after the user acted in the frame', () => {
    acted.current = false;
    const onSendPrompt = vi.fn();
    const { container } = render(<InlineWidget base={null} html="<div>hi</div>" prompts={{ sendPrompt: onSendPrompt }} />);
    const iframe = container.querySelector('iframe.inline-widget-frame') as HTMLIFrameElement;
    postFromIframe(iframe, { type: 'widget:sendPrompt', text: 'fix it' });
    expect(onSendPrompt).not.toHaveBeenCalled();
  });

  it('ignores messages from a foreign source', () => {
    const onSendPrompt = vi.fn();
    render(<InlineWidget base={null} html="<div>hi</div>" prompts={{ sendPrompt: onSendPrompt }} />);
    act(() => {
      window.dispatchEvent(
        new MessageEvent('message', { data: { type: 'widget:sendPrompt', text: 'x' }, source: window }),
      );
    });
    expect(onSendPrompt).not.toHaveBeenCalled();
  });
});

describe('InlineWidget — hover action bar + fullscreen', () => {
  beforeEach(() => {
    vi.stubGlobal('open', vi.fn(() => ({ print: vi.fn(), addEventListener: vi.fn() })));
    vi.stubGlobal('URL', { ...URL, createObjectURL: vi.fn(() => 'blob:x'), revokeObjectURL: vi.fn() });
  });

  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it('renders the overlay action bar (fullscreen, open, more menu)', () => {
    render(<InlineWidget base={null} html="<div>hi</div>" title="My widget" />);
    expect(screen.getByLabelText('filePanel:fullscreen')).toBeInTheDocument();
    expect(screen.getByLabelText('filePanel:openInNewTab')).toBeInTheDocument();
    // Download/PDF are consolidated into the secondary "more" menu.
    expect(screen.getByLabelText('filePanel:moreActions')).toBeInTheDocument();
    expect(screen.queryByLabelText('filePanel.copySource')).not.toBeInTheDocument();
    expect(screen.queryByLabelText('filePanel:downloadAsHtml')).not.toBeInTheDocument();
  });

  // jsdom has no `moveBefore`, so these open the fallback: a fresh copy of
  // the widget's document in the dialog, the widget's own frame left in place.
  it('opens the expanded view on the widget document, laid out at its inline width and enlarged', () => {
    render(<InlineWidget base={null} html="<div>hi</div>" title="My widget" />);
    const inline = document.querySelector('iframe.inline-widget-frame') as HTMLIFrameElement;
    fireEvent.click(screen.getByLabelText('filePanel:fullscreen'));
    const frame = document.querySelector('iframe.html-fullscreen-frame') as HTMLIFrameElement;
    expect(frame).toBeTruthy();
    expect(inline.closest('.inline-widget-slot')).toBeTruthy();
    // A srcDoc (not a served src): the inline document, which the dialog sizes
    // from the widget (fullscreenSize.test.ts holds the numbers).
    expect(frame.getAttribute('src')).toBeNull();
    expect(frame.getAttribute('srcdoc')).toContain('overflow-x: auto; overflow-y: hidden;');
    // Unmeasured here, the box is 560 x 150: flatter than 2.4:1, so it lays out narrower.
    expect(frame.style.width).toBe('440px');
    expect(frame.style.zoom).toBe('1.5');
  });

  // The srcDoc bakes the theme in at build time and is built once, when the
  // widget mounts inline; the dialog makes a fresh document from that same
  // string on every open. A theme the user changed in between reaches the
  // inline frame through useHtmlSandbox's observer, but this frame did not
  // exist to be pushed to, so without a push on load it opens wearing the
  // theme the thread was first rendered in.
  it('pushes the live theme into the fullscreen document when it loads', () => {
    render(<InlineWidget base={null} html="<div>hi</div>" title="My widget" />);
    fireEvent.click(screen.getByLabelText('filePanel:fullscreen'));
    const frame = document.querySelector('iframe.html-fullscreen-frame') as HTMLIFrameElement;
    const postMessage = vi.fn();
    Object.defineProperty(frame, 'contentWindow', { value: { postMessage }, configurable: true });
    fireEvent.load(frame);
    // '*' and not a real origin: the frame is sandboxed without
    // allow-same-origin, so it has no origin that can be named.
    expect(postMessage).toHaveBeenCalledWith(
      expect.objectContaining({ type: 'widget:themeUpdate' }),
      '*',
    );
  });

  it('sizes the dialog from the fresh copy once it reports, and waits for that report to open', () => {
    render(<InlineWidget base={null} html="<div>hi</div>" title="My widget" />);
    fireEvent.click(screen.getByLabelText('filePanel:fullscreen'));
    const dialog = document.querySelector('.html-fullscreen-modal') as HTMLElement;
    const stage = dialog.querySelector('.html-fullscreen-stage') as HTMLElement;
    // Nothing shows until the copy has drawn; until then it takes the chat's 150.
    expect(dialog).toHaveAttribute('data-pending');
    expect(stage.style.height).toBe('225px');
    const frame = document.querySelector('iframe.html-fullscreen-frame') as HTMLIFrameElement;
    postFromIframe(frame, { type: 'widget:resize', height: 200 });
    expect(dialog).not.toHaveAttribute('data-pending');
    expect(stage.style.height).toBe('300px');
    expect(frame.style.height).toBe('200px');
    // The widget in the chat hides once the copy is on screen, and shows again on close.
    const container = document.querySelector('.inline-widget-container') as HTMLElement;
    expect(container.style.visibility).toBe('hidden');
    fireEvent.keyDown(document.activeElement ?? document.body, { key: 'Escape' });
    expect(document.querySelectorAll('iframe')).toHaveLength(1);
    expect(container.style.visibility).toBe('');
  });

  // A tall widget scrolls in the dialog, and the hint for a refused click keeps
  // to the bottom of what shows (HtmlFullscreenModal.css). The rules that do
  // it need the frame and hint in one box in the stage, and the pad's bottom
  // padding as a value the hint's margin can carry.
  it('holds the fresh copy and its hint in one box, with the pad bottom for the hint', () => {
    retryAt.current = performance.now() + 3000;
    acted.current = false;
    render(<InlineWidget base={null} html="<div>hi</div>" widgetId="widget-t" prompts={{ draftPrompt: vi.fn() }} />);
    fireEvent.click(screen.getByLabelText('filePanel:fullscreen'));
    const frame = document.querySelector('iframe.html-fullscreen-frame') as HTMLIFrameElement;
    postFromIframe(frame, { type: 'widget:resize', height: 4000 });
    postFromIframe(frame, { type: 'widget:draftPrompt', text: 'note' });
    const stage = document.querySelector('.html-fullscreen-stage') as HTMLElement;
    expect(stage.children).toHaveLength(1);
    expect(stage.firstElementChild).toContainElement(frame);
    expect(stage.firstElementChild).toContainElement(document.querySelector('.frame-action-hint') as HTMLElement);
    const pad = document.querySelector('.html-fullscreen-frame-pad') as HTMLElement;
    expect(pad).toHaveAttribute('data-scrolls');
    expect(pad.style.getPropertyValue('--frame-pad-bottom')).toBe(pad.style.paddingBottom);
  });

  it('offers no actions until its base is decided', () => {
    render(<InlineWidget base={undefined} html="<div>hi</div>" />);
    expect(screen.queryByLabelText('filePanel:fullscreen')).not.toBeInTheDocument();
  });

  it('closes the dialog on a prompt call from it, then answers the call', () => {
    const onDraftPrompt = vi.fn();
    render(<InlineWidget base={null} html="<div>hi</div>" title="Picker" widgetId="widget-c9" prompts={{ draftPrompt: onDraftPrompt }} />);
    fireEvent.click(screen.getByLabelText('filePanel:fullscreen'));
    const frame = document.querySelector('iframe.html-fullscreen-frame') as HTMLIFrameElement;
    postFromIframe(frame, { type: 'widget:draftPrompt', text: 'note', data: { a: 1 } });
    expect(onDraftPrompt).toHaveBeenCalledWith('note', { data: { a: 1 }, widgetId: 'widget-c9', title: 'Picker' });
    expect(document.querySelector('iframe.html-fullscreen-frame')).toBeNull();
  });

  it('opens a blob tab when open-in-new-tab is clicked', () => {
    render(<InlineWidget base={null} html="<div>hi</div>" />);
    fireEvent.click(screen.getByLabelText('filePanel:openInNewTab'));
    expect(window.open).toHaveBeenCalledWith('blob:x', '_blank', 'noopener,noreferrer');
  });
});

// Where the browser can move a frame without reloading it (`moveBefore`), the
// expanded view takes the widget's own frame and hands it back: the same
// element, so its document, and what the person did in it, carry over.
describe('InlineWidget — expanding the live frame', () => {
  beforeEach(() => {
    vi.stubGlobal('open', vi.fn(() => ({ print: vi.fn(), addEventListener: vi.fn() })));
    vi.stubGlobal('URL', { ...URL, createObjectURL: vi.fn(() => 'blob:x'), revokeObjectURL: vi.fn() });
    Object.defineProperty(Element.prototype, 'moveBefore', {
      configurable: true,
      value(this: Element, node: Node, child: Node | null) {
        this.insertBefore(node, child);
      },
    });
  });

  afterEach(() => {
    // Unmounted first: a widget still expanded hands its frame back with `moveBefore`.
    cleanup();
    vi.unstubAllGlobals();
    delete (Element.prototype as { moveBefore?: unknown }).moveBefore;
  });

  it('moves the widget frame into the dialog and back, never making a second one', () => {
    render(<InlineWidget base={null} html="<div>hi</div>" title="My widget" />);
    const frame = document.querySelector('iframe.inline-widget-frame') as HTMLIFrameElement;
    expect(frame.closest('.inline-widget-slot')).toBeTruthy();
    fireEvent.click(screen.getByLabelText('filePanel:fullscreen'));
    expect(document.querySelector('iframe.html-fullscreen-frame')).toBeNull();
    expect(document.querySelectorAll('iframe')).toHaveLength(1);
    expect(frame.closest('.html-fullscreen-modal')).toBeTruthy();
    expect(frame.style.width).toBe('440px');
    expect(frame.style.zoom).toBe('1.5');
    // The chat keeps the widget's room while it is away.
    expect((document.querySelector('.inline-widget-slot') as HTMLElement).style.height).toBe('150px');
    fireEvent.keyDown(document.activeElement ?? document.body, { key: 'Escape' });
    expect(document.querySelector('.html-fullscreen-modal')).toBeNull();
    expect(frame.closest('.inline-widget-slot')).toBeTruthy();
    expect(frame.style.zoom).toBe('');
  });

  it('opens at once on a frame that has reported, and waits on one that has not', () => {
    render(<InlineWidget base={null} html="<div>hi</div>" title="My widget" />);
    const frame = document.querySelector('iframe.inline-widget-frame') as HTMLIFrameElement;
    fireEvent.click(screen.getByLabelText('filePanel:fullscreen'));
    const dialog = document.querySelector('.html-fullscreen-modal') as HTMLElement;
    expect(dialog).toHaveAttribute('data-pending');
    postFromIframe(frame, { type: 'widget:resize', height: 240 });
    expect(dialog).not.toHaveAttribute('data-pending');
    expect(frame.style.height).toBe('240px');
    fireEvent.keyDown(document.activeElement ?? document.body, { key: 'Escape' });

    fireEvent.click(screen.getByLabelText('filePanel:fullscreen'));
    expect(document.querySelector('.html-fullscreen-modal')).not.toHaveAttribute('data-pending');
  });

  it('draws the hint for a refused click over the frame, in the dialog while it is there', () => {
    const onDraftPrompt = vi.fn();
    render(<InlineWidget base={null} html="<div>hi</div>" widgetId="widget-h" prompts={{ draftPrompt: onDraftPrompt }} />);
    const frame = document.querySelector('iframe.inline-widget-frame') as HTMLIFrameElement;
    fireEvent.click(screen.getByLabelText('filePanel:fullscreen'));
    acted.current = false;
    retryAt.current = performance.now() + 3000;
    postFromIframe(frame, { type: 'widget:draftPrompt', text: 'note' });
    expect(onDraftPrompt).not.toHaveBeenCalled();
    const hint = document.querySelector('.frame-action-hint') as HTMLElement;
    expect(hint.closest('.html-fullscreen-modal')).toBeTruthy();
    fireEvent.keyDown(document.activeElement ?? document.body, { key: 'Escape' });
    expect(hint.closest('.inline-widget-slot')).toBeTruthy();
  });

  // The control that opened the dialog stays mounted, hidden with the widget,
  // so the dialog can hand focus back to it after a key: a keyboard user
  // closing the view is left where they were, not on <body>.
  it('hands focus back to the expand control after a keyboard close', async () => {
    render(<InlineWidget base={null} html="<div>hi</div>" />);
    const button = screen.getByLabelText('filePanel:fullscreen');
    button.focus();
    fireEvent.click(button);
    expect(document.activeElement?.closest('.html-fullscreen-modal')).toBeTruthy();
    expect(button).toBeInTheDocument();
    fireEvent.keyDown(document.activeElement ?? document.body, { key: 'Escape' });
    // The dialog restores focus once it has gone.
    await act(async () => { await new Promise((r) => setTimeout(r, 0)); });
    expect(document.querySelector('.html-fullscreen-modal')).toBeNull();
    expect(document.activeElement).toBe(button);
  });

  it('takes the frame back when the widget goes while it is expanded', () => {
    const { unmount } = render(<InlineWidget base={null} html="<div>hi</div>" />);
    const frame = document.querySelector('iframe.inline-widget-frame') as HTMLIFrameElement;
    fireEvent.click(screen.getByLabelText('filePanel:fullscreen'));
    expect(frame.closest('.html-fullscreen-modal')).toBeTruthy();
    const moves = vi.spyOn(Element.prototype as unknown as { moveBefore: (node: Node, child: Node | null) => void }, 'moveBefore');
    unmount();
    // Handed back to its slot before the dialog's elements left the page.
    expect((moves.mock.contexts.at(-1) as Element).className).toBe('inline-widget-slot');
    expect(document.querySelector('.html-fullscreen-modal')).toBeNull();
    expect(document.querySelectorAll('iframe')).toHaveLength(0);
  });

  it('plays the close before the dialog goes, from Esc or a prompt call alike', async () => {
    const had = Object.getOwnPropertyDescriptor(Element.prototype, 'animate');
    const finish: Array<() => void> = [];
    Object.defineProperty(Element.prototype, 'animate', {
      configurable: true,
      value: () => {
        let resolve = () => {};
        const finished = new Promise<void>((r) => { resolve = r; });
        finish.push(() => resolve());
        return { finished, playState: 'finished', currentTime: 0, cancel() {}, reverse() {}, effect: null };
      },
    });
    const settle = () => act(async () => { finish.splice(0).forEach((done) => done()); });
    try {
      const onDraftPrompt = vi.fn();
      render(<InlineWidget base={null} html="<div>hi</div>" widgetId="widget-m" prompts={{ draftPrompt: onDraftPrompt }} />);
      const frame = document.querySelector('iframe.inline-widget-frame') as HTMLIFrameElement;
      postFromIframe(frame, { type: 'widget:resize', height: 200 });

      fireEvent.click(screen.getByLabelText('filePanel:fullscreen'));
      await settle();
      fireEvent.keyDown(document.activeElement ?? document.body, { key: 'Escape' });
      expect(frame.closest('.html-fullscreen-modal')).toBeTruthy();
      await settle();
      expect(document.querySelector('.html-fullscreen-modal')).toBeNull();
      expect(frame.closest('.inline-widget-slot')).toBeTruthy();

      fireEvent.click(screen.getByLabelText('filePanel:fullscreen'));
      await settle();
      postFromIframe(frame, { type: 'widget:draftPrompt', text: 'note' });
      expect(onDraftPrompt).toHaveBeenCalledTimes(1);
      expect(document.querySelector('.html-fullscreen-modal')).toBeTruthy();
      await settle();
      expect(document.querySelector('.html-fullscreen-modal')).toBeNull();
    } finally {
      if (had) Object.defineProperty(Element.prototype, 'animate', had);
      else delete (Element.prototype as { animate?: unknown }).animate;
    }
  });

  it('answers a prompt call from the moved frame with the dialog closed first', () => {
    const onDraftPrompt = vi.fn();
    render(<InlineWidget base={null} html="<div>hi</div>" title="Picker" widgetId="widget-c9" prompts={{ draftPrompt: onDraftPrompt }} />);
    const frame = document.querySelector('iframe.inline-widget-frame') as HTMLIFrameElement;
    fireEvent.click(screen.getByLabelText('filePanel:fullscreen'));
    postFromIframe(frame, { type: 'widget:draftPrompt', text: 'note' });
    expect(onDraftPrompt).toHaveBeenCalledWith('note', { widgetId: 'widget-c9', title: 'Picker' });
    expect(document.querySelector('.html-fullscreen-modal')).toBeNull();
    expect(frame.closest('.inline-widget-slot')).toBeTruthy();
  });
});

describe('InlineWidget — frame policy', () => {
  it('frames the widget as a served report is framed', () => {
    const { container } = render(<InlineWidget base={null} html="<div>hi</div>" />);
    const iframe = container.querySelector('iframe.inline-widget-frame') as HTMLIFrameElement;
    expect(iframe.getAttribute('sandbox')).toBe(WIDGET_SANDBOX);
    expect(iframe.getAttribute('sandbox')).not.toContain('allow-same-origin');
    expect(iframe.getAttribute('sandbox')).not.toContain('allow-top-navigation');
    expect(iframe.getAttribute('allow')).toBe(SERVED_HTML_PERMISSIONS);
  });
});

describe('InlineWidget — bridge additions', () => {
  it('passes sendPrompt data on with the widget it came from', () => {
    const onSendPrompt = vi.fn();
    const { container } = render(
      <InlineWidget base={null} html="<div>hi</div>" title="Picker" widgetId="call_1" prompts={{ sendPrompt: onSendPrompt }} />,
    );
    const iframe = container.querySelector('iframe.inline-widget-frame') as HTMLIFrameElement;
    postFromIframe(iframe, { type: 'widget:sendPrompt', text: 'Compare these', data: { tickers: ['NVDA', 'AMD'] } });
    expect(onSendPrompt).toHaveBeenCalledWith('Compare these', {
      data: { tickers: ['NVDA', 'AMD'] },
      widgetId: 'call_1',
      title: 'Picker',
    });
  });

  it('drops sendPrompt data over the cap and still sends the text', () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    const onSendPrompt = vi.fn();
    const { container } = render(<InlineWidget base={null} html="<div>hi</div>" prompts={{ sendPrompt: onSendPrompt }} />);
    const iframe = container.querySelector('iframe.inline-widget-frame') as HTMLIFrameElement;
    postFromIframe(iframe, { type: 'widget:sendPrompt', text: 'go', data: { blob: 'x'.repeat(40_000) } });
    expect(onSendPrompt).toHaveBeenCalledWith('go', expect.objectContaining({ data: undefined }));
    expect(warn).toHaveBeenCalled();
    warn.mockRestore();
  });

  it('routes draftPrompt and startThread to their own handlers, with the widget their data came from', () => {
    const onSendPrompt = vi.fn();
    const onDraftPrompt = vi.fn();
    const onStartThread = vi.fn();
    const { container } = render(
      <InlineWidget
        base={null} html="<div>hi</div>" title="Picker" widgetId="call_3"
        prompts={{ sendPrompt: onSendPrompt, draftPrompt: onDraftPrompt, startThread: onStartThread }}
      />,
    );
    const iframe = container.querySelector('iframe.inline-widget-frame') as HTMLIFrameElement;
    postFromIframe(iframe, { type: 'widget:draftPrompt', text: '  Add a note ', data: { scenario: 'bull' } });
    postFromIframe(iframe, { type: 'widget:startThread', text: 'Explore the bear case' });
    expect(onDraftPrompt).toHaveBeenCalledWith('Add a note', { data: { scenario: 'bull' }, widgetId: 'call_3', title: 'Picker' });
    expect(onStartThread).toHaveBeenCalledWith('Explore the bear case', { data: undefined, widgetId: 'call_3', title: 'Picker' });
    expect(onSendPrompt).not.toHaveBeenCalled();
  });

  it('drops a prompt call with no text, data over the cap, and one the host does not answer', () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    const onSendPrompt = vi.fn();
    const onStartThread = vi.fn();
    const { container } = render(
      <InlineWidget base={null} html="<div>hi</div>" prompts={{ sendPrompt: onSendPrompt, startThread: onStartThread }} />,
    );
    const iframe = container.querySelector('iframe.inline-widget-frame') as HTMLIFrameElement;
    postFromIframe(iframe, { type: 'widget:startThread', text: '   ', data: { a: 1 } });
    postFromIframe(iframe, { type: 'widget:startThread', text: 7 });
    postFromIframe(iframe, { type: 'widget:startThread', text: 'go', data: { blob: 'x'.repeat(40_000) } });
    // No draft handler here: the call does nothing, and nothing else answers it.
    postFromIframe(iframe, { type: 'widget:draftPrompt', text: 'note' });
    expect(onStartThread.mock.calls).toEqual([['go', expect.objectContaining({ data: undefined })]]);
    expect(warn).toHaveBeenCalledWith('[widget] startThread data dropped: not JSON or over 32 KB serialized');
    expect(onSendPrompt).not.toHaveBeenCalled();
    warn.mockRestore();
  });

  it('keeps localStorage writes and seeds the next render with them', () => {
    const first = render(<InlineWidget base={null} html="<div>hi</div>" widgetId="call_2" />);
    const iframe = first.container.querySelector('iframe.inline-widget-frame') as HTMLIFrameElement;
    postFromIframe(iframe, { type: 'widget:storage', key: 'pick', value: 'NVDA' });
    postFromIframe(iframe, { type: 'widget:storage', key: 'gone', value: 'x' });
    postFromIframe(iframe, { type: 'widget:storage', key: 'gone', value: null });
    // The frame that wrote it keeps its document: no reload per write.
    expect(iframe.getAttribute('srcdoc')).toContain('})({});');
    first.unmount();

    const second = render(<InlineWidget base={null} html="<div>hi</div>" widgetId="call_2" />);
    const iframe2 = second.container.querySelector('iframe.inline-widget-frame') as HTMLIFrameElement;
    expect(iframe2.getAttribute('srcdoc')).toContain('})({"pick":"NVDA"});');
  });

  // Each frame holds its own copy of the items: unless the other's writes reach
  // it, its next read-modify-write puts back what the other just changed.
  it('hands each frame the writes the other makes, once its document has loaded', () => {
    render(<InlineWidget base={null} html="<div>hi</div>" widgetId="call_sync" />);
    const inline = document.querySelector('iframe.inline-widget-frame') as HTMLIFrameElement;
    fireEvent.load(inline);
    const toInline = vi.spyOn(inline.contentWindow!, 'postMessage');
    fireEvent.click(screen.getByLabelText('filePanel:fullscreen'));
    const full = document.querySelector('iframe.html-fullscreen-frame') as HTMLIFrameElement;
    const toFull = vi.spyOn(full.contentWindow!, 'postMessage');
    const sync = (key: string, value: string) => ({ type: 'widget:storageSync', write: { key, value } });

    postFromIframe(inline, { type: 'widget:storage', key: 'early', value: '1' });
    expect(toFull).not.toHaveBeenCalledWith(sync('early', '1'), '*');
    fireEvent.load(full);
    expect(toFull).toHaveBeenCalledWith(sync('early', '1'), '*');

    postFromIframe(full, { type: 'widget:storage', key: 'pick', value: 'AMD' });
    expect(toInline).toHaveBeenCalledWith(sync('pick', 'AMD'), '*');
    expect(toFull).not.toHaveBeenCalledWith(sync('pick', 'AMD'), '*');
  });

  it('opens the lightbox on a zoom request, and only for an image URL', () => {
    const { container } = render(<InlineWidget base={null} html="<div>hi</div>" />);
    const iframe = container.querySelector('iframe.inline-widget-frame') as HTMLIFrameElement;
    postFromIframe(iframe, { type: 'widget:zoom', src: 'javascript:alert(1)' });
    expect(document.querySelector('img.max-w-\\[90vw\\]')).toBeNull();
    postFromIframe(iframe, { type: 'widget:zoom', src: 'https://example.com/a.png', alt: 'A' });
    const img = screen.getByAltText('A');
    expect(img.getAttribute('src')).toBe('https://example.com/a.png');
  });

  it('ignores diagnostics and inspect answers', () => {
    const onSendPrompt = vi.fn();
    const { container } = render(<InlineWidget base={null} html="<div>hi</div>" prompts={{ sendPrompt: onSendPrompt }} />);
    const iframe = container.querySelector('iframe.inline-widget-frame') as HTMLIFrameElement;
    postFromIframe(iframe, { type: 'widget:diag', kind: 'error', message: 'boom' });
    postFromIframe(iframe, { type: 'widget:inspected', report: {} });
    expect(onSendPrompt).not.toHaveBeenCalled();
    expect(iframe.style.height).toBe('150px');
  });
});
