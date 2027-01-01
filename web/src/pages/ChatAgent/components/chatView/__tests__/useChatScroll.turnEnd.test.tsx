/**
 * The end of a reply lands after isStreaming has gone false: the commit that
 * ends the turn adds its actions, then the typewriter types out what it still
 * held. A reader riding the end must be carried through that, and a settled
 * transcript must not be followed for good.
 *
 * The follow glides over animation frames, which the fake timers run, so each
 * check lets a glide finish first.
 */
import React from 'react';
import { describe, it, expect, vi } from 'vitest';
import { render, act } from '@testing-library/react';
import { useChatScroll } from '../useChatScroll';
import { end, glide, grow, measureViewport, observe, scrollTo, stubScrolling, viewport } from './chatScrollHarness';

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
  });
  return (
    <div ref={api.scrollAreaRef}>
      <div data-radix-scroll-area-viewport ref={measureViewport}>
        <div data-message-id="a0" />
      </div>
    </div>
  );
}

describe('a reader following a reply as its turn ends', () => {
  stubScrolling();

  async function followToTurnEnd() {
    const { rerender } = render(<Harness isStreaming />);
    // The reader's own scroll ends the entry pin, so only the follow is left
    // to carry them.
    act(() => {
      viewport().dispatchEvent(new Event('wheel'));
      scrollTo(end());
    });
    observe();
    grow(40);
    await glide();
    expect(viewport().scrollTop).toBe(end());
    rerender(<Harness isStreaming={false} />);
  }

  it('is carried to the end of what lands after the stream stops', async () => {
    await followToTurnEnd();
    grow(32);
    await act(async () => { vi.advanceTimersByTime(300); });
    grow(49);
    await glide();
    expect(viewport().scrollTop).toBe(end());
  });

  it('is left alone once the finished transcript has been quiet', async () => {
    await followToTurnEnd();
    grow(32);
    await act(async () => { vi.advanceTimersByTime(1600); });
    const settled = viewport().scrollTop;
    expect(settled).toBe(end());
    grow(200);
    await glide();
    expect(viewport().scrollTop).toBe(settled);
  });

  it('glides to the end over several frames rather than jumping there', async () => {
    await followToTurnEnd();
    const from = viewport().scrollTop;
    grow(120);
    await act(async () => { vi.advanceTimersByTime(17); });
    const first = viewport().scrollTop;
    expect(first).toBeGreaterThan(from);
    expect(first).toBeLessThan(end());
    await glide();
    expect(viewport().scrollTop).toBe(end());
  });
});
