/**
 * A reader who stays put and goes up into the history mid-turn has left on
 * their own. The turn ending below them is not the follow letting go: they
 * are not held where the turn put them, so nothing reads them as parked.
 */
import React from 'react';
import { describe, it, expect, vi } from 'vitest';
import { render, act } from '@testing-library/react';
import { useChatScroll } from '../useChatScroll';
import { end, glide, grow, measureViewport, observe, scrollTo, stubScrolling, viewport } from './chatScrollHarness';

let scroll: ReturnType<typeof useChatScroll>;

function Harness({ isStreaming }: { isStreaming: boolean }) {
  const api = useChatScroll({
    activeAgentId: 'main',
    messages: [{ id: 'a0' }],
    isActive: true,
    isActiveRef: { current: true },
    isLoadingHistory: false,
    historyLoadFailed: false,
    isStreaming,
    currentThreadId: 't1',
    threadId: 't1',
    stayPut: true,
  });
  React.useEffect(() => { scroll = api; });
  return (
    <div ref={api.scrollAreaRef}>
      <div data-radix-scroll-area-viewport ref={measureViewport}>
        <div data-message-id="a0" />
      </div>
    </div>
  );
}

describe('a reader who stays put and scrolls up into the history mid-turn', () => {
  stubScrolling();

  it('is not read as parked when the turn ends below them', async () => {
    const { rerender } = render(<Harness isStreaming />);
    act(() => { scrollTo(end()); });
    observe();
    // Their send claims the view, its pin finds no message to land on, and
    // they leave for the history.
    act(() => { scroll.follow.rejoin('send'); });
    await act(async () => { vi.advanceTimersByTime(3000); });
    act(() => {
      viewport().dispatchEvent(new Event('wheel'));
      scrollTo(400);
    });
    expect(scroll.jumpPill.visible).toBe(true);
    expect(scroll.parked).toBe(false);

    rerender(<Harness isStreaming={false} />);
    expect(viewport().scrollTop).toBe(400);
    expect(scroll.jumpPill.visible).toBe(true);
    expect(scroll.parked).toBe(false);
  });

  // The reply outgrew the view while they were away, so the follow never let
  // go of them. Coming back to its end is the request the jump is.
  it('is carried from the end they scroll back to', async () => {
    render(<Harness isStreaming />);
    act(() => { scrollTo(end()); });
    observe();
    act(() => { scroll.follow.rejoin('send'); });
    await act(async () => { vi.advanceTimersByTime(3000); });
    act(() => {
      viewport().dispatchEvent(new Event('wheel'));
      scrollTo(400);
    });
    grow(600);

    act(() => {
      viewport().dispatchEvent(new Event('wheel'));
      scrollTo(end());
    });
    expect(scroll.jumpPill.visible).toBe(false);
    grow(300);
    await glide();
    expect(viewport().scrollTop).toBe(end());
    expect(scroll.jumpPill.visible).toBe(false);
  });
});
