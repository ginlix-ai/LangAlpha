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
import type { TurnJump } from '../useTurnJump';

const turns = (from: number, to: number) =>
  Array.from({ length: to - from + 1 }, (_, i) => ({ id: `u${from + i}`, role: 'user', turnIndex: from + i }));

const load = vi.fn(async () => {});
const reveal = vi.fn(() => true);
const toNewest = vi.fn();
const place = vi.fn();
const uncoverChat = vi.fn();

/** Mounts the jump, by a navigation to `turn`, or by none (null) for a
 *  quote's press, which the hook's setter takes. */
function jumpTo(turn: number | 'latest' | null, messages: Record<string, unknown>[], status: OlderHistoryStatus = 'idle', root: HTMLElement | null = null) {
  return renderHook(
    (props: { messages: Record<string, unknown>[]; status: OlderHistoryStatus }) =>
      useFocusTurn({
        isActive: true,
        ready: true,
        onMain: true,
        showMain: () => {},
        uncoverChat,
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

async function press(view: { result: { current: { openQuoted: (quote: ConversationQuote) => void } } }, q: ConversationQuote) {
  act(() => view.result.current.openQuoted(q));
  await frame();
}

beforeEach(() => {
  vi.useFakeTimers();
  vi.clearAllMocks();
});
afterEach(() => vi.useRealTimers());

describe('useFocusTurn', () => {
  it('overrides the saved position once without paging or highlighting any turn', async () => {
    const view = jumpTo('latest', turns(400, 420));
    await frame();
    expect(toNewest).toHaveBeenCalledTimes(1);
    view.rerender({ messages: turns(400, 421), status: 'idle' });
    await frame();
    expect(toNewest).toHaveBeenCalledTimes(1);
    expect(reveal).not.toHaveBeenCalled();
    expect(load).not.toHaveBeenCalled();
  });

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
    expect(reveal).toHaveBeenCalledWith('u3', undefined, undefined);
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
    expect(reveal).toHaveBeenCalledWith('a3', { said: 'said-c1' }, undefined);
    expect(root.querySelector('[data-said="said-c1"]')!.classList.contains('turn-focus-enter')).toBe(true);
    expect(root.querySelector('[data-said="said-c0"]')!.classList.contains('turn-focus-enter')).toBe(false);
    expect(root.querySelector('[data-message-id]')!.classList.contains('turn-focus-enter')).toBe(false);
  });

  it('tells two bot messages apart by number when their turns reused one call id', async () => {
    const messages = [...turns(0, 0), posted('a0', 0, 'c1', 1), ...turns(1, 1), posted('a1', 1, 'c1', 2)];
    const view = jumpTo(null, messages, 'end');
    await press(view, quote({ number: 2, turn_index: 1 }));
    expect(reveal).toHaveBeenCalledTimes(1);
    expect(reveal).toHaveBeenCalledWith('a1', { said: 'said-c1' }, undefined);
  });

  it('finds a person\'s message sent mid-turn by its request key, and one that opened a turn by the turn', async () => {
    const messages = [
      { id: 'u0', role: 'user', turnIndex: 0 },
      { id: 's0', role: 'user', turnIndex: 0, steeringDelivered: true, requestKey: 'rk-1' },
      { id: 'u1', role: 'user', turnIndex: 1 },
    ];
    const view = jumpTo(null, messages, 'end');
    await press(view, quote({ author: 'user', turn_index: 0, request_key: 'rk-1' }));
    expect(reveal).toHaveBeenLastCalledWith('s0', undefined, undefined);
    await press(view, quote({ author: 'user', turn_index: 1 }));
    expect(reveal).toHaveBeenLastCalledWith('u1', undefined, undefined);
  });

  it('goes nowhere once what it was asked for is dropped, and says nothing', async () => {
    const view = jumpTo(3, turns(400, 420));
    await frame();
    expect(load).toHaveBeenCalledTimes(1);
    act(() => view.result.current.drop());
    view.rerender({ messages: turns(0, 420), status: 'idle' });
    await frame();
    expect(reveal).not.toHaveBeenCalled();
    expect(toNewest).not.toHaveBeenCalled();
  });

  it('uncovers the chat for each place it goes to', async () => {
    const view = jumpTo(1, turns(0, 2));
    expect(uncoverChat).toHaveBeenCalledTimes(1);
    act(() => view.result.current.jump({ target: 2 }));
    expect(uncoverChat).toHaveBeenCalledTimes(2);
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

  describe('at the words a search found', () => {
    const messages = [{ id: 'u3', role: 'user', turnIndex: 3 }, { id: 'a3', role: 'assistant', turnIndex: 3 }];
    const rootOf = (answer: string) => {
      const root = document.createElement('div');
      root.innerHTML = `<div data-message-id="u3"><div class="pf-bubble">gross margin?</div></div><div data-message-id="a3"><div class="markdown-root">${answer}</div></div>`;
      document.body.append(root);
      return root;
    };
    const spotOf = () => (reveal.mock.lastCall as unknown as [string, unknown, (() => Range | null) | undefined])[2];
    const agent = { side: 'agent', words: 'margin' } as const;
    const goTo = (root: HTMLElement, also: Partial<TurnJump> = {}) => {
      const view = jumpTo(null, messages, 'end', root);
      act(() => view.result.current.jump({ target: 3, match: agent, ...also }));
      return view;
    };
    afterEach(() => document.body.replaceChildren());

    it('brings the words of the side that matched into view and tints their paragraph', async () => {
      const root = rootOf('<p>Opening.</p><p>The margin held.</p>');
      goTo(root);
      await frame();
      expect(reveal).toHaveBeenCalledTimes(1);
      expect(reveal).toHaveBeenCalledWith('u3', undefined, expect.any(Function));
      expect(spotOf()!()!.startContainer.textContent).toBe('The margin held.');
      expect(root.querySelector('.turn-focus-enter')!.textContent).toBe('The margin held.');
    });

    it('opens the turn\'s folded work for words shown nowhere else, then lands on them', async () => {
      const root = rootOf('<p>Done.</p>');
      const view = goTo(root);
      await frame();
      expect(view.result.current.openWork).toEqual({ turn: 3 });
      expect(reveal).not.toHaveBeenCalled();

      root.querySelector('.markdown-root')!.innerHTML = '<p>Checking the margin first.</p><p>Done.</p>';
      await frame();
      expect(spotOf()!()!.startContainer.textContent).toBe('Checking the margin first.');
    });

    it('lands on the message sent while the turn ran that said them, past the turn\u2019s own', async () => {
      const root = document.createElement('div');
      root.innerHTML = ['u3', 's3', 'a3'].map((id) => `<div data-message-id="${id}"><div class="pf-bubble"><p>margin in ${id}</p></div></div>`).join('');
      document.body.append(root);
      const said = [
        { id: 'u3', role: 'user', turnIndex: 3, requestKey: 'k-0' },
        { id: 's3', role: 'user', turnIndex: 3, requestKey: 'k-1', steeringDelivered: true },
        { id: 'a3', role: 'assistant', turnIndex: 3 },
      ];
      const land = async (message: string) => {
        const view = jumpTo(null, said, 'end', root);
        act(() => view.result.current.jump({ target: 3, match: { words: 'margin', side: 'user', message } }));
        await frame();
        return view.result.current.landed;
      };
      expect(await land('k-1')).toMatchObject({ message: 'k-1', side: 'user', said: 'margin in s3' });
      expect(reveal).toHaveBeenLastCalledWith('s3', undefined, expect.any(Function));
      // Waited for while the turn's other messages are drawn and it is not yet.
      const late = root.querySelector('[data-message-id="s3"]')!;
      late.remove();
      reveal.mockClear();
      const view = jumpTo(null, said, 'end', root);
      act(() => view.result.current.jump({ target: 3, match: { words: 'margin', side: 'user', message: 'k-1' } }));
      await frame();
      expect(reveal).not.toHaveBeenCalled();
      root.append(late);
      await frame();
      expect(view.result.current.landed).toMatchObject({ message: 'k-1' });
      // One sent with no key is named by its place, and the address by it too.
      Object.assign(said[1], { requestKey: undefined });
      expect(await land('1')).toMatchObject({ message: '1', said: 'margin in s3' });
      // One no bubble carries leaves it to the side that said them.
      expect(await land('gone')).toMatchObject({ message: null, said: 'margin in u3' });
    });

    it('keeps to the message that matched when another in the turn says the words as a phrase', async () => {
      const root = document.createElement('div');
      root.innerHTML = '<div data-message-id="u3"><div class="pf-bubble">gross sales and margin?</div></div><div data-message-id="a3"><div class="markdown-root"><p>The gross margin held.</p></div></div>';
      document.body.append(root);
      const view = goTo(root, { match: { side: 'user', words: 'gross margin' }, find: true });
      await frame();
      expect(view.result.current.landed).toMatchObject({ side: 'user', said: 'gross sales and margin?' });
    });

    it('lands on the turn when it shows the words nowhere', async () => {
      const root = rootOf('<p>Done.</p>');
      goTo(root);
      await act(async () => { await vi.advanceTimersByTimeAsync(600); });
      expect(reveal).toHaveBeenCalledTimes(1);
      expect(reveal).toHaveBeenCalledWith('u3', undefined, undefined);
      expect(root.querySelector('[data-message-id="u3"]')!.classList.contains('turn-focus-enter')).toBe(true);
    });
  });

  it('steps a find through every match in the turn, on both sides, and no further', async () => {
    const root = document.createElement('div');
    root.innerHTML = '<div data-message-id="u3"><div class="pf-bubble">gross margin?</div></div><div data-message-id="a3"><div class="markdown-root"><p>The margin held.</p></div></div>';
    document.body.append(root);
    const view = jumpTo(null, [{ id: 'u3', role: 'user', turnIndex: 3 }, { id: 'a3', role: 'assistant', turnIndex: 3 }], 'end', root);
    act(() => view.result.current.jump({ target: 3, match: { side: 'agent', words: 'margin' }, end: 'last', find: true }));
    await frame();
    const at = () => (reveal.mock.lastCall as unknown as [string, unknown, () => Range | null])[2]()!.startContainer.textContent;
    const step = (by: 1 | -1) => {
      let stepped = false;
      act(() => { stepped = view.result.current.stepMark(by); });
      return stepped;
    };
    expect(at()).toBe('The margin held.');
    expect(view.result.current.landed).toMatchObject({ turn: 3, side: 'agent', said: 'The margin held.' });
    expect(step(1)).toBe(false);
    expect(step(-1)).toBe(true);
    expect(at()).toBe('gross margin?');
    expect(view.result.current.landed).toMatchObject({ turn: 3, side: 'user', said: 'gross margin?' });
    expect(step(-1)).toBe(false);
    act(() => view.result.current.focusLanded());
    expect(document.activeElement).toBe(root.querySelector('[data-message-id="u3"]'));

    // A jump that lands nowhere stands on nothing, not on the match before it.
    act(() => view.result.current.jump({ target: 9, match: { side: 'agent', words: 'margin' }, find: true }));
    await frame();
    expect(view.result.current).toMatchObject({ missed: 'missing', landed: null });
    expect(step(1)).toBe(false);
    document.body.replaceChildren();
  });

  it('waits no longer for words a turn never draws while the thread streams', async () => {
    const root = document.createElement('div');
    root.innerHTML = '<div data-message-id="a3"><div class="markdown-root"><p>Done.</p></div></div>';
    const messages = [{ id: 'a3', role: 'assistant', turnIndex: 3 }];
    const view = jumpTo(null, messages, 'end', root);
    act(() => view.result.current.jump({ target: 3, match: { side: 'agent', words: 'margin' }, find: true }));
    for (let i = 0; i < 6; i++) {
      await act(async () => { await vi.advanceTimersByTimeAsync(100); });
      view.rerender({ messages: [...messages, { id: `s${i}`, role: 'assistant', turnIndex: 4 }], status: 'end' });
    }
    await frame();
    expect(reveal).toHaveBeenCalledTimes(1);
    expect(view.result.current.going).toBeNull();
  });

  it('tells a find that its turn is gone, and moves its reader nowhere', async () => {
    const view = jumpTo(null, turns(0, 5), 'end');
    act(() => view.result.current.jump({ target: 9, match: { side: 'user', words: 'margin' }, find: true }));
    await frame();
    expect(view.result.current.missed).toBe('missing');
    expect(toNewest).not.toHaveBeenCalled();
  });

  it('lands on the first bubble a turn draws when the one that opened it is not drawn', async () => {
    const root = document.createElement('div');
    root.innerHTML = '<div data-message-id="a4b"></div>';
    jumpTo(4, [{ id: 'a4', role: 'assistant', turnIndex: 4 }, { id: 'a4b', role: 'assistant', turnIndex: 4 }], 'end', root);
    await frame();
    expect(reveal).toHaveBeenCalledWith('a4b', undefined, undefined);
  });
});
