import { useRef, type ReactNode } from 'react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { act, fireEvent, render, screen } from '@testing-library/react';
import { PostActionsBar } from '../PostActions';
import { REST_MS, usePostActions } from '../usePostActions';

function List({ onQuote = vi.fn(), onComment, copy, about }: { onQuote?: (words: string | null) => void; onComment?: (words: string | null) => void; copy?: string; about?: ReactNode }) {
  const ref = useRef<HTMLDivElement>(null);
  const actions = usePostActions(ref, true);
  return (
    <div ref={ref} data-posts-scroll="">
      {['a', 'b'].map((key) => (
        <div key={key} data-post-row={key} data-post-actions="" tabIndex={0} data-testid={`row-${key}`} {...actions.rowHandlers}>
          {about}
          <div className="pf-bubble" data-testid={`bubble-${key}`}>words of {key} <a href="#x">a link</a></div>
          {actions.target?.key === key && (
            <PostActionsBar target={actions.target} end={false} copyText={copy ?? key} onQuote={onQuote} onComment={onComment} onDone={() => actions.setTarget(null)} />
          )}
        </div>
      ))}
      <p data-testid="elsewhere">elsewhere</p>
    </div>
  );
}

const tap = (el: Element) => {
  fireEvent.pointerDown(el, { pointerType: 'touch' });
  fireEvent.click(el);
};

/** Focus as the browser tells it apart, which jsdom does not. */
function focus(el: HTMLElement, by: 'keyboard' | 'click') {
  const own = Element.prototype.matches;
  const matches = vi.spyOn(Element.prototype, 'matches').mockImplementation(function (this: Element, selector: string) {
    return selector === ':focus-visible' ? by === 'keyboard' : own.call(this, selector);
  });
  fireEvent.focus(el);
  matches.mockRestore();
}

describe('post actions', () => {
  describe('under a mouse', () => {
    beforeEach(() => { vi.useFakeTimers(); });
    afterEach(() => { vi.useRealTimers(); });
    const move = (el: Element, x: number, y = 10) => fireEvent.pointerMove(el, { pointerType: 'mouse', clientX: x, clientY: y });
    const wait = (ms: number) => act(() => { vi.advanceTimersByTime(ms); });
    const bar = () => screen.queryByTestId('post-actions');

    it('shows the bar once the mouse rests on a message, and quotes the whole post', () => {
      const onQuote = vi.fn();
      render(<List onQuote={onQuote} />);
      move(screen.getByTestId('bubble-a'), 10);
      wait(REST_MS - 1);
      expect(bar()).toBeNull();
      wait(1);
      expect(bar()).toBeTruthy();
      expect(screen.queryByTestId('post-action-comment')).toBeNull();
      fireEvent.click(screen.getByTestId('post-action-quote'));
      expect(onQuote).toHaveBeenCalledWith(null);
      fireEvent.pointerLeave(screen.getByTestId('row-a'), { pointerType: 'mouse' });
      expect(bar()).toBeNull();
    });

    it('shows nothing for a mouse that passes over, or keeps moving on the message', () => {
      render(<List />);
      for (let x = 10; x < 200; x += 20) {
        move(screen.getByTestId('bubble-a'), x);
        wait(REST_MS / 2);
      }
      fireEvent.pointerLeave(screen.getByTestId('row-a'), { pointerType: 'mouse' });
      wait(REST_MS * 2);
      expect(bar()).toBeNull();
    });

    it('shows it again for a mouse that left and came back to the same spot', () => {
      render(<List />);
      move(screen.getByTestId('bubble-a'), 10);
      fireEvent.pointerLeave(screen.getByTestId('row-a'), { pointerType: 'mouse', clientX: 500, clientY: 500 });
      move(screen.getByTestId('bubble-a'), 10);
      wait(REST_MS);
      expect(bar()).toBeTruthy();
    });

    it('shows nothing beside the message, nor where the list scrolled under a still mouse', () => {
      render(<List />);
      move(screen.getByTestId('row-a'), 400);
      wait(REST_MS * 2);
      expect(bar()).toBeNull();
      move(screen.getByTestId('bubble-b'), 400);
      wait(REST_MS * 2);
      expect(bar()).toBeNull();
    });
  });

  it('is not brought up by the focus a click gives a message', () => {
    render(<List />);
    focus(screen.getByTestId('row-a'), 'click');
    expect(screen.queryByTestId('post-actions')).toBeNull();
    focus(screen.getByTestId('row-a'), 'keyboard');
    expect(screen.getByTestId('post-actions')).toBeTruthy();
  });

  it('offers no Copy on a message of files alone, which has no words to copy', () => {
    render(<List copy="" />);
    focus(screen.getByTestId('row-a'), 'keyboard');
    expect(screen.getByTestId('post-action-quote')).toBeTruthy();
    expect(screen.queryByTestId('post-action-copy')).toBeNull();
  });

  it('offers Comment where the place takes comments', () => {
    const onComment = vi.fn();
    render(<List onComment={onComment} />);
    focus(screen.getByTestId('row-b'), 'keyboard');
    fireEvent.click(screen.getByTestId('post-action-comment'));
    expect(onComment).toHaveBeenCalledWith(null);
  });

  it('shows the bar on a tap of the bubble, not of a link in it, and hides it on a tap elsewhere', () => {
    render(<List />);
    tap(screen.getAllByText('a link')[0]);
    expect(screen.queryByTestId('post-actions')).toBeNull();
    tap(screen.getByTestId('bubble-a'));
    expect(screen.getByTestId('post-actions')).toBeTruthy();
    fireEvent.pointerDown(screen.getByTestId('elsewhere'), { pointerType: 'touch' });
    expect(screen.queryByTestId('post-actions')).toBeNull();
  });

  it('keeps clear of the line naming the file a message is about', () => {
    const box = (left: number, top: number, right: number, bottom: number) => new DOMRect(left, top, right - left, bottom - top);
    const boxes = (rowRight: number) => function (this: Element) {
      if (this.hasAttribute('data-post-row')) return box(0, 0, rowRight, 120);
      if (this.hasAttribute('data-post-about')) return box(0, 10, 250, 30);
      if (this.classList.contains('pf-bubble')) return box(0, 34, 260, 120);
      return box(0, -400, 800, 400);
    };
    const size = vi.spyOn(HTMLElement.prototype, 'offsetWidth', 'get').mockReturnValue(100);
    const tall = vi.spyOn(HTMLElement.prototype, 'offsetHeight', 'get').mockReturnValue(30);
    const rects = vi.spyOn(Element.prototype, 'getBoundingClientRect');
    const about = <span data-post-about="">commented on deck.html</span>;
    try {
      // Room beside the line: past its right end.
      rects.mockImplementation(boxes(600));
      const wide = render(<List about={about} />);
      focus(screen.getByTestId('row-a'), 'keyboard');
      expect(parseFloat(screen.getByTestId('post-actions').style.left)).toBeGreaterThan(250);
      wide.unmount();
      // None: over it.
      rects.mockImplementation(boxes(300));
      render(<List about={about} />);
      focus(screen.getByTestId('row-a'), 'keyboard');
      expect(parseFloat(screen.getByTestId('post-actions').style.top)).toBe(10 - 30);
    } finally {
      for (const spy of [size, tall, rects]) spy.mockRestore();
    }
  });

  it('offers the bar for words selected in one post, and quotes only them', async () => {
    const onQuote = vi.fn();
    render(<List onQuote={onQuote} />);
    // jsdom lays nothing out, so a range has no boxes of its own.
    Range.prototype.getClientRects = () => [new DOMRect(0, 0, 40, 16)] as unknown as DOMRectList;
    Range.prototype.getBoundingClientRect = () => new DOMRect(0, 0, 40, 16);
    const words = screen.getByTestId('bubble-a').firstChild!;
    const range = document.createRange();
    range.setStart(words, 0);
    range.setEnd(words, 5);
    await act(async () => {
      fireEvent.mouseDown(screen.getByTestId('bubble-a'));
      window.getSelection()!.removeAllRanges();
      window.getSelection()!.addRange(range);
      fireEvent.mouseUp(screen.getByTestId('bubble-a'));
      await new Promise((done) => { setTimeout(done, 300); });
    });
    fireEvent.click(screen.getByTestId('post-action-quote'));
    expect(onQuote).toHaveBeenCalledWith('words');
    window.getSelection()!.removeAllRanges();
  });
});
