/**
 * A row's content waits for its box to open. The box is done moving when the
 * content comes in, so nothing shifts under it, and a row that left while its
 * content waited shows it again when it comes back, where it used to come back
 * with the box open and nothing in it.
 */
import { StrictMode, useRef, useState } from 'react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { act, fireEvent, render, waitFor } from '@testing-library/react';
import { AnimatePresence } from '@/lib/framer';
import { CountToggleContext, useCountToggle, type CountToggle, type PanelRow } from '../countToggle';
import { LiveRow } from '../LiveRow';

const HEIGHT = 60;
const Zone = ({ show }: { show: boolean }) => (
  <AnimatePresence>{show && <LiveRow key="row"><span>Reading a filing</span></LiveRow>}</AnimatePresence>
);
/** A count over the rows it counts, which arrives as they fold away. */
function Counted({ folded, label = 'Ran 1 search' }: { folded: boolean; label?: string }) {
  const list = useRef<HTMLDivElement>(null);
  return (
    <>
      <div data-testid="count"><AnimatePresence initial={false}>
        {folded && <LiveRow key="count" over={list}><span>{label}</span></LiveRow>}
      </AnimatePresence></div>
      <div ref={list} data-testid="rows"><AnimatePresence initial={false}>
        {!folded && <LiveRow key="row"><span>Grep</span></LiveRow>}
      </AnimatePresence></div>
    </>
  );
}
const pause = (ms: number) => act(() => new Promise<void>((resolve) => { setTimeout(resolve, ms); }));

describe('a row opening', () => {
  beforeEach(() => {
    // jsdom lays nothing out, and a row with no boxes is left alone.
    const rect = new DOMRect(0, 0, 300, HEIGHT);
    vi.spyOn(Element.prototype, 'getBoundingClientRect').mockReturnValue(rect);
    vi.spyOn(Element.prototype, 'getClientRects').mockReturnValue([rect] as unknown as DOMRectList);
  });
  afterEach(() => vi.restoreAllMocks());

  it('has opened all the way by the time its content comes in', async () => {
    const { container } = render(<Zone show />);
    const box = container.firstElementChild as HTMLElement;
    const content = box.firstElementChild as HTMLElement;
    let heightAtArrival: string | null = null;
    new MutationObserver(() => {
      if (content.style.opacity === '') heightAtArrival ??= box.style.height;
    }).observe(content, { attributes: true, attributeFilter: ['style'] });
    await waitFor(() => expect(heightAtArrival).not.toBeNull(), { timeout: 3000 });
    expect(heightAtArrival).toBe(`${HEIGHT}px`);
  });

  it('shows its content again when it left before the box had opened', async () => {
    const { container, rerender } = render(<Zone show />);
    const box = container.firstElementChild as HTMLElement;
    const content = box.firstElementChild as HTMLElement;
    expect(content.style.opacity).toBe('0');
    await pause(40);
    rerender(<Zone show={false} />);
    await pause(40);
    rerender(<Zone show />);
    await waitFor(() => expect(parseFloat(box.style.height)).toBeCloseTo(HEIGHT, 0), { timeout: 3000 });
    expect(content.style.opacity).toBe('');
    expect(content.style.transform).toBe('');
  });

  it('shows its content when its effects are replayed while it waits', async () => {
    const { container } = render(<StrictMode><Zone show /></StrictMode>);
    const box = container.firstElementChild as HTMLElement;
    await waitFor(() => expect(box.style.height).toBe(`${HEIGHT}px`), { timeout: 3000 });
    expect((box.firstElementChild as HTMLElement).style.opacity).toBe('');
  });

  it('keeps its content on screen when it grows just after the panel brought it back', async () => {
    const land = (row: PanelRow) => { row.paint(row.to, 1); row.land(); };
    const toggle: CountToggle = { panel: { join: land, start: () => {} }, step: null, stepHeight: null };
    const Counted = ({ show, by = null, label = 'Grep' }: { show: boolean; by?: CountToggle | null; label?: string }) => (
      <CountToggleContext value={by}>
        <AnimatePresence>{show && <LiveRow key="row" steps={['grep']}><span>{label}</span></LiveRow>}</AnimatePresence>
      </CountToggleContext>
    );
    const { container, rerender } = render(<Counted show />);
    await pause(30);
    rerender(<Counted show={false} />);
    await pause(30);
    rerender(<Counted show by={toggle} />);
    vi.spyOn(Element.prototype, 'getBoundingClientRect').mockReturnValue(new DOMRect(0, 0, 300, HEIGHT + 20));
    rerender(<Counted show label="Grep segment revenue" />);
    await pause(20);
    expect((container.firstElementChild!.firstElementChild as HTMLElement).style.opacity).toBe('');
  });

  it('comes in over the rows it takes the place of, trading its height for theirs', async () => {
    const { getByTestId, rerender } = render(<Counted folded={false} />);
    rerender(<Counted folded />);
    const count = getByTestId('count').firstElementChild as HTMLElement;
    const leaving = getByTestId('rows').firstElementChild as HTMLElement;
    // Drawn at once, not after a box that would push the rows down.
    expect((count.firstElementChild as HTMLElement).style.opacity).toBe('');
    expect(count.style.overflow).toBe('visible');
    let most = 0;
    while (leaving.isConnected) {
      most = Math.max(most, parseFloat(count.style.height || '0') + parseFloat(leaving.style.height || '0'));
      await pause(8);
    }
    // One frame of slack between the two clocks.
    expect(most).toBeLessThan(HEIGHT * 1.15);
    await waitFor(() => expect(count.style.height).toBe(`${HEIGHT}px`), { timeout: 3000 });
    expect(count.style.overflow).toBe('hidden');
  });

  it('never passes its height when it grows while it takes their place', async () => {
    const { getByTestId, rerender } = render(<Counted folded={false} />);
    rerender(<Counted folded />);
    const count = getByTestId('count').firstElementChild as HTMLElement;
    const heightOf = () => parseFloat(count.style.height || '0');
    await waitFor(() => expect(heightOf()).toBeGreaterThan(HEIGHT * 0.3), { interval: 5 });
    const grown = new DOMRect(0, 0, 300, HEIGHT + 20);
    vi.spyOn(Element.prototype, 'getBoundingClientRect').mockReturnValue(grown);
    rerender(<Counted folded label="Ran 1 search and more" />);
    let most = 0;
    for (let i = 0; i < 60; i++) {
      await pause(8);
      most = Math.max(most, heightOf());
    }
    expect(most).toBe(HEIGHT + 20);
  });

  it('is whole when shown again, having come back while its view was hidden', async () => {
    for (const wait of [40, 700]) {
      const { container, rerender, unmount } = render(<Zone show />);
      await pause(wait);
      rerender(<Zone show={false} />);
      await pause(200);
      vi.spyOn(Element.prototype, 'getClientRects').mockReturnValue([] as unknown as DOMRectList);
      rerender(<Zone show />);
      await pause(600);
      vi.spyOn(Element.prototype, 'getClientRects').mockReturnValue([new DOMRect(0, 0, 300, HEIGHT)] as unknown as DOMRectList);
      // Any mutation stands in for the resize a view shown again reports.
      container.querySelector('span')!.append('.');
      await pause(20);
      const box = container.firstElementChild as HTMLElement;
      expect(box.style.height).toBe(`${HEIGHT}px`);
      expect((box.firstElementChild as HTMLElement).style.opacity).toBe('');
      unmount();
    }
  });

  it('is there at once when it arrived while nobody was looking', () => {
    vi.spyOn(document, 'hidden', 'get').mockReturnValue(true);
    const { container } = render(<Zone show />);
    const box = container.firstElementChild as HTMLElement;
    expect(box.style.height).toBe(`${HEIGHT}px`);
    expect((box.firstElementChild as HTMLElement).style.opacity).toBe('');
  });

  it('joins the panel that brings its rows back while it was taking their place', async () => {
    const joined: PanelRow[] = [];
    const toggle: CountToggle = { panel: { join: (row) => { joined.push(row); }, start: () => {} }, step: null, stepHeight: null };
    const view = (folded: boolean, by: CountToggle | null) => <CountToggleContext value={by}><Counted folded={folded} /></CountToggleContext>;
    const { getByTestId, rerender } = render(view(false, null));
    rerender(view(true, null));
    await pause(60);
    const count = getByTestId('count').firstElementChild as HTMLElement;
    expect(count.style.overflow).toBe('visible');
    rerender(view(true, toggle));
    expect(joined.map((row) => [row.box, row.to])).toEqual([[count, HEIGHT]]);
    expect(count.style.overflow).toBe('hidden');
    // Landed, it is an ordinary row again, and a later toggle leaves it be.
    act(() => { joined[0].paint(HEIGHT, 1); joined[0].land(); });
    rerender(view(true, { ...toggle }));
    expect(joined).toHaveLength(1);
  });

  it('ends whole when the reader opens it and shuts it again before it is open', async () => {
    const Block = () => {
      const list = useRef<HTMLDivElement>(null);
      const [open, setOpen] = useState(true);
      const [counted, setCounted] = useState(false);
      const { toggle, noteToggle } = useCountToggle(null);
      return (
        <CountToggleContext value={toggle}>
          <button onClick={() => { setCounted(true); setOpen(false); }}>finish</button>
          <button onClick={(e) => { noteToggle(e.currentTarget); setOpen((was) => !was); }}>toggle</button>
          <div data-testid="count"><AnimatePresence initial={false}>
            {counted && <LiveRow key="count" over={list}><span>Ran 1 search</span></LiveRow>}
          </AnimatePresence></div>
          <div ref={list} data-testid="rows"><AnimatePresence initial={false}>
            {open && <LiveRow key="grep" steps={['grep']}><span>Grep</span></LiveRow>}
            <LiveRow key="bash" steps={['bash']}><span>bash</span></LiveRow>
          </AnimatePresence></div>
        </CountToggleContext>
      );
    };
    for (const between of [0, 40, 120]) {
      const { getByTestId, getByText, unmount } = render(<Block />);
      fireEvent.click(getByText('finish'));
      await pause(60);
      fireEvent.click(getByText('toggle'));
      if (between) await pause(between);
      fireEvent.click(getByText('toggle'));
      const count = getByTestId('count').firstElementChild as HTMLElement;
      await waitFor(() => expect(getByTestId('rows').children).toHaveLength(1), { timeout: 3000 });
      await pause(400);
      expect(count.style.height).toBe(`${HEIGHT}px`);
      expect((count.firstElementChild as HTMLElement).style.opacity).toBe('');
      unmount();
    }
  });

  it('is simply there when it arrived in a thread out of view', async () => {
    const animate = vi.fn(() => ({ cancel: () => {} }));
    (Element.prototype as unknown as { animate: unknown }).animate = animate;
    try {
      vi.spyOn(Element.prototype, 'getClientRects').mockReturnValue([] as unknown as DOMRectList);
      const { container } = render(<Zone show />);
      const content = container.firstElementChild!.firstElementChild as HTMLElement;
      await pause(600);
      vi.spyOn(Element.prototype, 'getClientRects').mockReturnValue([new DOMRect(0, 0, 300, HEIGHT)] as unknown as DOMRectList);
      container.querySelector('span')!.append('.');
      await pause(20);
      expect((container.firstElementChild as HTMLElement).style.height).toBe(`${HEIGHT}px`);
      expect(content.style.opacity).toBe('');
      expect(animate.mock.contexts).not.toContain(content);
    } finally {
      delete (Element.prototype as unknown as { animate?: unknown }).animate;
    }
  });
});
