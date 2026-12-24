/** The address holds a thread's find: a navigation brings one, and each step writes the turn it went to. */
import { useEffect } from 'react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { act, fireEvent, render, renderHook, waitFor } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { MemoryRouter, Route, Routes, useLocation, useNavigate } from 'react-router';
import type { SearchResponse } from '@/api/search';
import { useThreadFind } from '../useThreadFind';
import { useFocusTurn } from '../useFocusTurn';
import type { Landed } from '../useTurnJump';

const searchConversations = vi.hoisted(() => vi.fn());
vi.mock('@/api/search', () => ({ searchConversations }));

const turnJump = { jump: vi.fn(), endFind: vi.fn(), stepMark: vi.fn(() => false), focusLanded: vi.fn(), landed: null as Landed | null, going: null, missed: null };

const answer = (turns: number[], also: Partial<SearchResponse> = {}) => ({
  threads: [], files: [], failed: [],
  turns: turns.map((turn) => ({ thread_id: 't', turn_index: turn, side: 'agent', snippet: `margin ${turn}` })),
  next_cursor: { threads: null, turns: null, files: null },
  ...also,
});

function mount(entry: string, panel: HTMLElement | null = null, covered = false) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const view = renderHook(
    () => ({
      find: useThreadFind({ isActive: true, threadId: 't', onMain: true, turnJump, panel: { current: panel }, covered }),
      search: useLocation().search,
      navigate: useNavigate(),
    }),
    {
      wrapper: ({ children }) => (
        <QueryClientProvider client={client}>
          <MemoryRouter initialEntries={[entry]}>
            <Routes><Route path="*" element={children} /></Routes>
          </MemoryRouter>
        </QueryClientProvider>
      ),
    },
  );
  return view.result;
}

beforeEach(() => {
  vi.clearAllMocks();
  searchConversations.mockResolvedValue(answer([7, 2, 5]));
});
afterEach(() => vi.restoreAllMocks());

const jumps = () => turnJump.jump.mock.calls.map(([jump]) => [jump.target, jump.end]);

describe('useThreadFind', () => {
  it('is closed until the address names a find', () => {
    expect(mount('/chat/t/t').current.find).toBeNull();
    expect(turnJump.jump).not.toHaveBeenCalled();
  });

  it('goes where the address says, and says which message of how many that is', async () => {
    const result = mount('/chat/t/t?find=gross+margin&turn=5&in=agent');
    expect(turnJump.jump).toHaveBeenCalledWith({ target: 5, match: { side: 'agent', words: 'gross margin', turn: 5 }, end: undefined, find: true });
    await waitFor(() => expect(result.current.find).toMatchObject({ at: 2, count: 3, text: 'gross margin' }));
    expect(jumps()).toHaveLength(1);
  });

  it('says whose message it stands on, a colleague’s as theirs', async () => {
    const page = answer([5]);
    Object.assign(page.turns[0], { side: 'user', author: { name: 'Lee' } });
    searchConversations.mockResolvedValue(page);
    const result = mount('/chat/t/t?find=margin&turn=5');
    await waitFor(() => expect(result.current.find?.here).toEqual({ side: 'user', said: 'margin 5', author: { name: 'Lee' } }));
  });

  it('names who wrote the message stood on, where a turn holds several people\u2019s', async () => {
    const page = answer([5, 5]);
    Object.assign(page.turns[0], { side: 'user', message_id: 'k-1', author: { name: 'Lee' } });
    Object.assign(page.turns[1], { side: 'user' });
    searchConversations.mockResolvedValue(page);
    const stand = (message: string | null, theirs = false) => {
      turnJump.landed = { match: undefined, turn: 5, side: 'user', message, theirs, said: 'margin' };
      return mount('/chat/t/t?find=margin&turn=5');
    };
    const theirs = stand('k-1', true);
    await waitFor(() => expect(theirs.current.find?.here?.author).toEqual({ name: 'Lee' }));
    expect(theirs.current.find!.count).toBe(1);
    const mine = stand(null);
    await waitFor(() => expect(mine.current.find?.here).toBeTruthy());
    expect(mine.current.find!.here!.author).toBeNull();
    // Said by a message the search did not match whole: never the reader's.
    const part = stand('k-9', true);
    await waitFor(() => expect(part.current.find?.here).toBeTruthy());
    expect(part.current.find!.here!.author).toEqual({ name: null });
    turnJump.landed = null;
  });

  it('stops reading at 200 matches, though a few turns hold them all', async () => {
    let pages = 0;
    searchConversations.mockImplementation(async () => answer(Array.from({ length: 50 }, (_, i) => i % 5), {
      next_cursor: { threads: null, turns: ++pages < 8 ? 'more' : null, files: null },
    }));
    const result = mount('/chat/t/t?find=margin&turn=4');
    await waitFor(() => expect(result.current.find).toMatchObject({ count: 5, more: true }));
    expect(searchConversations).toHaveBeenCalledTimes(4);
  });

  it('steps through the messages, writing each to the address and jumping to it once', async () => {
    const result = mount('/chat/t/t?find=margin&turn=5&in=agent');
    await waitFor(() => expect(result.current.find?.count).toBe(3));
    act(() => result.current.find!.step(1));
    expect(result.current.search).toBe('?find=margin&turn=7&in=agent');
    // Round from the newest to the oldest.
    act(() => result.current.find!.step(1));
    expect(result.current.search).toBe('?find=margin&turn=2&in=agent');
    act(() => result.current.find!.step(-1));
    expect(jumps()).toEqual([[5, undefined], [7, 'first'], [2, 'first'], [7, 'last']]);

    // Matches left in the message come first.
    turnJump.stepMark.mockReturnValueOnce(true);
    act(() => result.current.find!.step(1));
    expect(jumps()).toHaveLength(4);
  });

  it('takes the same hit picked again as a new jump', async () => {
    const path = '/chat/t/t?find=margin&turn=5&in=agent';
    const result = mount(path);
    act(() => void result.current.navigate(path));
    expect(jumps()).toEqual([[5, undefined], [5, undefined]]);
  });

  it('opens on ⌘F, goes to the newest message that says what is typed, and leaves the address clean when closed', async () => {
    const result = mount('/chat/t/t?file=a.md');
    act(() => void fireEvent.keyDown(window, { key: 'f', metaKey: true, ctrlKey: false }));
    if (!result.current.find) act(() => void fireEvent.keyDown(window, { key: 'f', ctrlKey: true }));
    expect(result.current.find).toMatchObject({ text: '', takesFocus: true });

    act(() => result.current.find!.onText('margin'));
    await waitFor(() => expect(result.current.search).toBe('?file=a.md&find=margin&turn=7&in=agent'));
    expect(jumps()).toEqual([[7, 'last']]);

    act(() => result.current.find!.close());
    expect(result.current).toMatchObject({ find: null, search: '?file=a.md' });
    expect(turnJump.endFind).toHaveBeenCalled();
  });

  it('steps on \u2318G, and leaves it to the browser while focus is in the panel', async () => {
    const panel = document.createElement('div');
    panel.tabIndex = -1;
    document.body.append(panel);
    const result = mount('/chat/t/t?find=margin&turn=5&in=agent', panel);
    await waitFor(() => expect(result.current.find!.at).toBe(2));
    turnJump.jump.mockClear();
    // True where the page took the key. Either modifier, as the keyboard has it.
    const pressed = () => [{ metaKey: true }, { ctrlKey: true }].some((held) => !fireEvent.keyDown(window, { key: 'g', ...held }));
    panel.focus();
    let took!: boolean;
    act(() => { took = pressed(); });
    expect([took, jumps()]).toEqual([false, []]);
    panel.blur();
    act(() => { took = pressed(); });
    expect([took, jumps()]).toEqual([true, [[7, 'first']]]);
    panel.remove();
  });

  it('takes focus back when the bar already open is asked for again', () => {
    const result = mount('/chat/t/t?find=margin&turn=5');
    const field = document.body.appendChild(document.createElement('input'));
    result.current.find!.inputRef.current = field;
    act(() => void result.current.navigate('/chat/t/t?find=wafer&turn=5'));
    expect(document.activeElement).not.toBe(field);
    act(() => void result.current.navigate('/chat/t/t?find='));
    expect(document.activeElement).toBe(field);
    field.remove();
  });

  it('leaves \u2318F to the browser under a panel that lies over the chat', () => {
    const result = mount('/chat/t/t', null, true);
    const left = [{ metaKey: true }, { ctrlKey: true }].every((held) => fireEvent.keyDown(window, { key: 'f', ...held }));
    expect([left, result.current.find]).toEqual([true, null]);
  });

  it('says that nothing matches, or what was searched instead of a misspelled word', async () => {
    searchConversations.mockResolvedValue(answer([]));
    const none = mount('/chat/t/t?find=');
    act(() => none.current.find!.onText('zebra'));
    await waitFor(() => expect(none.current.find!.trouble).toBe('none'));

    searchConversations.mockResolvedValue(answer([3], { corrected: 'margin' }));
    const near = mount('/chat/t/t?find=');
    act(() => near.current.find!.onText('margni'));
    await waitFor(() => expect(near.current.find!.corrected).toBe('margin'));
    // Marked and shared as the word the messages say, the field as typed.
    await waitFor(() => expect(near.current.search).toBe('?find=margin&turn=3&in=agent'));
    expect(near.current.find!.text).toBe('margni');
  });

  it('leaves out what a subagent said, and reads on to the last page', async () => {
    searchConversations
      .mockResolvedValueOnce({ ...answer([7]), next_cursor: { threads: null, turns: 'c', files: null } })
      .mockResolvedValueOnce(answer([1]));
    const result = mount('/chat/t/t?find=margin&turn=1&in=agent');
    await waitFor(() => expect(result.current.find).toMatchObject({ at: 1, count: 2, more: false }));
    expect(searchConversations.mock.calls.map(([asked]) => asked.tasks)).toEqual([false, false]);
  });
});

/** Two threads the ChatView cache keeps mounted, reading one address, each with its real jump. */
describe('across the threads kept mounted', () => {
  const reveal = { a: vi.fn(() => true), b: vi.fn(() => true) };
  const roots: Record<string, HTMLElement> = {};
  const finds: Record<string, ReturnType<typeof useThreadFind>> = {};
  let router: { path: string; navigate: ReturnType<typeof useNavigate> };
  const paths: string[] = [];
  const messages = [
    { id: 'u3', role: 'user', turnIndex: 3 },
    { id: 's3', role: 'user', turnIndex: 3, requestKey: 'k-1', steeringDelivered: true },
    { id: 'a3', role: 'assistant', turnIndex: 3 },
  ];
  const nothing = { load: async () => {}, place: () => {}, status: 'end' as const, ready: true, messages };

  function Chat({ id }: { id: 'a' | 'b' }) {
    const { pathname } = useLocation();
    const isActive = pathname === `/chat/t/${id}`;
    const turnJump = useFocusTurn({ ...nothing, isActive, reveal: reveal[id], scrollRoot: () => roots[id] });
    const find = useThreadFind({ isActive, threadId: id, onMain: true, turnJump, panel: { current: null } });
    useEffect(() => { finds[id] = find; });
    return null;
  }
  function Router() {
    const { pathname, search } = useLocation();
    const navigate = useNavigate();
    useEffect(() => { router = { path: pathname + search, navigate }; paths.push(router.path); });
    return null;
  }
  const show = (entries: string[]) => {
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    render(
      <QueryClientProvider client={client}>
        <MemoryRouter initialEntries={entries}><Chat id="a" /><Chat id="b" /><Router /></MemoryRouter>
      </QueryClientProvider>,
    );
  };
  const landedOn = () => (reveal.a.mock.lastCall as unknown as [string, unknown, () => Range | null])[2]()!.startContainer.textContent;

  beforeEach(() => {
    for (const id of ['a', 'b']) {
      roots[id] = document.createElement('div');
      roots[id].innerHTML = '<div data-message-id="u3"><div class="pf-bubble">gross margin?</div></div><div data-message-id="a3"><div class="markdown-root"><p>The margin held.</p></div></div>';
      document.body.append(roots[id]);
    }
    searchConversations.mockResolvedValue({ ...answer([]), turns: [{ thread_id: 'a', turn_index: 3, side: 'user', snippet: 'gross margin?' }] });
  });
  afterEach(() => document.body.replaceChildren());

  it('lands again when Back returns to a find it took before', async () => {
    show(['/chat/t/a?find=margin&turn=3&in=agent']);
    await waitFor(() => expect(reveal.a).toHaveBeenCalledTimes(1));
    act(() => void router.navigate('/chat/t/b'));
    expect(finds).toMatchObject({ a: null, b: null });
    act(() => void router.navigate(-1));
    await waitFor(() => expect(reveal.a).toHaveBeenCalledTimes(2));
    expect(landedOn()).toBe('The margin held.');
  });

  it('names in the address the message each step stands on, for a refresh to come back to', async () => {
    roots.a.children[0].insertAdjacentHTML('afterend', '<div data-message-id="s3"><div class="pf-bubble">and margin by region</div></div>');
    show(['/chat/t/a?find=margin&turn=3']);
    await waitFor(() => expect(landedOn()).toBe('gross margin?'));
    expect(router.path).toBe('/chat/t/a?find=margin&turn=3');
    await waitFor(() => expect(finds.a!.count).toBe(1));
    act(() => finds.a!.step(1));
    await waitFor(() => expect(router.path).toBe('/chat/t/a?find=margin&turn=3&msg=k-1'));
    act(() => finds.a!.step(1));
    await waitFor(() => expect(router.path).toBe('/chat/t/a?find=margin&turn=3&in=agent'));
    act(() => finds.a!.step(-1));
    await waitFor(() => expect(router.path).toBe('/chat/t/a?find=margin&turn=3&msg=k-1'));
  });

  it('writes nothing typed in one thread to the address of the next', async () => {
    show(['/chat/t/a?find=']);
    act(() => finds.a!.onText('margin'));
    await waitFor(() => expect(router.path).toContain('turn=3'));
    act(() => finds.a!.onText('held'));
    await waitFor(() => expect(router.path).toContain('find=held'));
    // Its answer is at hand, and the reader leaves before it is asked for.
    act(() => finds.a!.onText('margin'));
    act(() => void router.navigate('/chat/t/b'));
    await act(async () => { await new Promise((done) => setTimeout(done, 400)); });
    expect(router.path).toBe('/chat/t/b');
  });

  it('comes back to the address, not to what was typed there and never answered', async () => {
    show(['/chat/t/a?find=']);
    act(() => finds.a!.onText('held'));
    await waitFor(() => expect(router.path).toContain('find=held'));
    act(() => void router.navigate('/chat/t/a?find=margin&turn=3&in=agent'));
    await waitFor(() => expect(finds.a!.count).toBe(1));
    act(() => finds.a!.onText('held'));
    act(() => void router.navigate('/chat/t/b'));
    await act(async () => { await new Promise((done) => setTimeout(done, 400)); });
    act(() => void router.navigate(-1));
    await act(async () => { await new Promise((done) => setTimeout(done, 400)); });
    expect(router.path).toBe('/chat/t/a?find=margin&turn=3&in=agent');
    expect(finds.a!.text).toBe('margin');
  });

  it('goes to the other side of the message it is on without writing the old side over it', async () => {
    show(['/chat/t/a?find=margin&turn=3&in=agent']);
    await waitFor(() => expect(reveal.a).toHaveBeenCalledTimes(1));
    paths.length = 0;
    act(() => void router.navigate('/chat/t/a?find=margin&turn=3'));
    await waitFor(() => expect(finds.a!.here).toMatchObject({ side: 'user' }));
    expect(new Set(paths)).toEqual(new Set(['/chat/t/a?find=margin&turn=3']));
  });

  it('names the side it stands on, in the address and to a screen reader', async () => {
    show(['/chat/t/a?find=']);
    act(() => finds.a!.onText('margin'));
    // The search has the question; the newest match is in the answer.
    await waitFor(() => expect(router.path).toBe('/chat/t/a?find=margin&turn=3&in=agent'));
    expect(finds.a!.here).toMatchObject({ side: 'agent', said: 'The margin held.' });
    act(() => finds.a!.step(-1));
    await waitFor(() => expect(router.path).toBe('/chat/t/a?find=margin&turn=3'));
    expect(finds.a!.here).toMatchObject({ side: 'user', said: 'gross margin?' });
    expect(reveal.a).toHaveBeenCalledTimes(2);
  });
});
