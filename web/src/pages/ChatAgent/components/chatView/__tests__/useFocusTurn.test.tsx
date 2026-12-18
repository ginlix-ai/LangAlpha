/**
 * A jump to an old turn pages back toward it a bounded page at a time, and
 * asks once more for a page that failed. A quote's press goes to its
 * original the same way, and one gone moves nobody.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { act, renderHook } from '@testing-library/react';
import { MemoryRouter } from 'react-router';
import type { ConversationQuote } from '@/types/chat';
import type { OlderHistoryStatus } from '../../../session/history/historyWindow';
import { useFocusTurn } from '../useFocusTurn';

const turns = (from: number, to: number) =>
  Array.from({ length: to - from + 1 }, (_, i) => ({ id: `u${from + i}`, role: 'user', turnIndex: from + i }));

const load = vi.fn(async () => {});
const reveal = vi.fn(() => true);
const toNewest = vi.fn();
const place = vi.fn();

/** Mounts the jump, by a navigation to `turn`, or by none (null) for a
 *  quote's press, which the hook's setter takes. */
function jumpTo(turn: number | null, messages: Record<string, unknown>[], status: OlderHistoryStatus = 'idle', root: HTMLElement | null = null) {
  return renderHook(
    (props: { messages: Record<string, unknown>[]; status: OlderHistoryStatus }) =>
      useFocusTurn({
        isActive: true,
        ready: true,
        onMain: true,
        showMain: () => {},
        messages: props.messages,
        status: props.status,
        load,
        place,
        reveal,
        toNewest,
        scrollRoot: () => root,
      }),
    {
      initialProps: { messages, status },
      wrapper: ({ children }) => (
        <MemoryRouter initialEntries={[{ pathname: '/chat/t/x', state: turn === null ? null : { focusTurn: turn } }]}>{children}</MemoryRouter>
      ),
    },
  );
}

// The steps run on the next frame; the fake clock drives it.
const frame = () => act(async () => { await vi.advanceTimersByTimeAsync(20); });

const quote = (q: Partial<ConversationQuote>): ConversationQuote => ({
  number: 1, author: 'bot', text: '', turn_index: 0, request_key: null, ...q,
});

/** A reply in turn `turnIndex` whose call `call` posted message `number`. */
const posted = (id: string, turnIndex: number, call: string, number: number) => ({
  id, role: 'assistant', turnIndex,
  toolCallProcesses: {
    [call]: { toolName: 'send_message', toolCallResult: { artifact: { type: 'conversation_message', number }, content: 'status: sent' } },
  },
});

async function press(view: { result: { current: (quote: ConversationQuote) => void } }, q: ConversationQuote) {
  act(() => view.result.current(q));
  await frame();
}

beforeEach(() => {
  vi.useFakeTimers();
  vi.clearAllMocks();
});
afterEach(() => vi.useRealTimers());

describe('useFocusTurn', () => {
  it('asks for older pages again until the turn is in, then reveals it', async () => {
    const view = jumpTo(3, turns(400, 420));
    await frame();
    expect(load).toHaveBeenCalledTimes(1);
    expect(load).toHaveBeenLastCalledWith(place, 3);

    // A page landed short of the turn: the jump asks for the next.
    view.rerender({ messages: turns(300, 420), status: 'idle' });
    await frame();
    expect(load).toHaveBeenCalledTimes(2);

    view.rerender({ messages: turns(0, 420), status: 'idle' });
    await frame();
    expect(load).toHaveBeenCalledTimes(2);
    expect(reveal).toHaveBeenCalledWith('u3', undefined);
    expect(toNewest).not.toHaveBeenCalled();
  });

  it('asks once more for a page that failed, and gives up on a second failure', async () => {
    const view = jumpTo(3, turns(400, 420), 'failed');
    await frame();
    expect(load).not.toHaveBeenCalled();
    expect(toNewest).not.toHaveBeenCalled();

    await act(async () => { await vi.advanceTimersByTimeAsync(1000); });
    expect(load).toHaveBeenCalledTimes(1);

    view.rerender({ messages: turns(400, 420), status: 'loading' });
    view.rerender({ messages: turns(400, 420), status: 'failed' });
    await act(async () => { await vi.advanceTimersByTimeAsync(1100); });
    expect(load).toHaveBeenCalledTimes(1);
    expect(toNewest).toHaveBeenCalledTimes(1);
  });

  it('asks again a second after the failure while the thread streams', async () => {
    const view = jumpTo(3, turns(400, 420), 'failed');
    // A streaming thread re-renders the view with new messages every few hundred ms.
    for (let i = 0; i < 4; i++) {
      await act(async () => { await vi.advanceTimersByTimeAsync(300); });
      view.rerender({ messages: [...turns(400, 420), { id: `s${i}`, role: 'assistant', turnIndex: 420 }], status: 'failed' });
    }
    expect(load).toHaveBeenCalledTimes(1);
    expect(load).toHaveBeenLastCalledWith(place, 3);
  });

  it('pages in a quoted bot message\'s turn, then lands on and tints that message alone', async () => {
    const root = document.createElement('div');
    root.innerHTML = '<div data-message-id="a3"><div data-said="said-c0"></div><div data-said="said-c1"></div></div>';
    const view = jumpTo(null, turns(400, 420), 'idle', root);
    await press(view, quote({ number: 7, turn_index: 3 }));
    expect(load).toHaveBeenLastCalledWith(place, 3);

    view.rerender({ messages: [...turns(0, 3), posted('a3', 3, 'c1', 7), ...turns(4, 420)], status: 'idle' });
    await frame();
    expect(reveal).toHaveBeenCalledWith('a3', { said: 'said-c1' });
    expect(root.querySelector('[data-said="said-c1"]')!.classList.contains('turn-focus-enter')).toBe(true);
    expect(root.querySelector('[data-said="said-c0"]')!.classList.contains('turn-focus-enter')).toBe(false);
    expect(root.querySelector('[data-message-id]')!.classList.contains('turn-focus-enter')).toBe(false);
  });

  it('tells two bot messages apart by number when their turns reused one call id', async () => {
    const messages = [...turns(0, 0), posted('a0', 0, 'c1', 1), ...turns(1, 1), posted('a1', 1, 'c1', 2)];
    const view = jumpTo(null, messages, 'end');
    await press(view, quote({ number: 2, turn_index: 1 }));
    expect(reveal).toHaveBeenCalledTimes(1);
    expect(reveal).toHaveBeenCalledWith('a1', { said: 'said-c1' });
  });

  it('finds a person\'s message sent mid-turn by its request key, and one that opened a turn by the turn', async () => {
    const messages = [
      { id: 'u0', role: 'user', turnIndex: 0 },
      { id: 's0', role: 'user', turnIndex: 0, steeringDelivered: true, requestKey: 'rk-1' },
      { id: 'u1', role: 'user', turnIndex: 1 },
    ];
    const view = jumpTo(null, messages, 'end');
    await press(view, quote({ author: 'user', turn_index: 0, request_key: 'rk-1' }));
    expect(reveal).toHaveBeenLastCalledWith('s0', undefined);
    await press(view, quote({ author: 'user', turn_index: 1 }));
    expect(reveal).toHaveBeenLastCalledWith('u1', undefined);
  });

  it('leaves the reader where they are when a quote\'s original is gone', async () => {
    const view = jumpTo(null, [...turns(0, 2), posted('a1', 1, 'c1', 4)], 'idle');
    await press(view, quote({ number: 5, turn_index: 1 }));
    await press(view, quote({ author: 'user', turn_index: 1, request_key: 'rk-gone' }));
    await press(view, quote({ number: 5, turn_index: null }));
    expect(reveal).not.toHaveBeenCalled();
    expect(load).not.toHaveBeenCalled();
    expect(toNewest).not.toHaveBeenCalled();
  });
});
