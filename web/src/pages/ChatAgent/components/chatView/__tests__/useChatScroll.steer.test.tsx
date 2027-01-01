/**
 * A steer, a message into the turn still running, takes the reader to the
 * turn's end. For a reader who asked the page to stay put that end is where
 * they are carried from, as the jump carries them: letting go there would
 * leave their message at the bottom edge and everything said to it under the
 * fold.
 */
import React from 'react';
import { describe, it, expect } from 'vitest';
import { render, act } from '@testing-library/react';
import { useChatScroll } from '../useChatScroll';
import { end, glide, grow, measureViewport, observe, scrollTo, stubScrolling, viewport } from './chatScrollHarness';

let scroll: ReturnType<typeof useChatScroll>;

function Harness() {
  const api = useChatScroll({
    activeAgentId: 'main',
    messages: [{ id: 'a0' }],
    isActive: true,
    isActiveRef: { current: true },
    isLoadingHistory: false,
    historyLoadFailed: false,
    isStreaming: true,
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

describe('a steer from a reader who stays put', () => {
  stubScrolling();

  it('is carried with the reply from the end it takes them to', async () => {
    render(<Harness />);
    // Up in the turn, away from its end.
    act(() => {
      viewport().dispatchEvent(new Event('wheel'));
      scrollTo(800);
    });
    observe();
    expect(scroll.jumpPill.visible).toBe(true);

    act(() => { scroll.follow.rejoin('steer'); });
    await glide();
    expect(viewport().scrollTop).toBe(end());

    // Their message, then the reply to it.
    grow(100);
    await glide();
    grow(400);
    await glide();
    expect(viewport().scrollTop).toBe(end());
    expect(scroll.jumpPill.visible).toBe(false);
  });
});
