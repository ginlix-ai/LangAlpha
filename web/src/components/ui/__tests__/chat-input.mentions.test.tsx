/** The `@` menu in the composer: what it offers by place, and what a pick sends. */
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { act, cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react';
import { MemoryRouter } from 'react-router';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { searchConversations } from '@/api/search';
import { getRecentThreads, getWorkspaceThreads } from '@/pages/ChatAgent/utils/api';
import { recentThreadsQuery } from '@/pages/ChatAgent/utils/threadQueries';
import ChatInput, { type ChatInputProps } from '../chat-input';
import { copyDraft } from '../chat-input.clipboard';
import { quoteToken } from '../chat-input.draftTokens';
import { threadMention } from '../chat-input.threadMentions';
import { words } from './tokenWords';

const api = vi.hoisted(() => ({
  shared: { enabled: false, data: undefined as unknown, isError: false },
  botsPending: false,
  botsOn: true,
  byWorkspace: [] as unknown[],
  recent: [] as unknown[],
  botThreads: [] as unknown[],
  features: [] as string[],
}));

vi.mock('@/pages/ChatAgent/utils/api', () => ({
  getSkills: vi.fn().mockResolvedValue([]),
  getModelMetadata: vi.fn().mockResolvedValue({}),
  getWorkspaces: vi.fn().mockResolvedValue({ workspaces: [{ workspace_id: 'ws-2', name: 'Launch' }], total: 1 }),
  getWorkspaceThreads: vi.fn(async () => ({ threads: api.byWorkspace })),
  getRecentThreads: vi.fn(async () => ({ threads: api.recent })),
}));
vi.mock('@/api/search', async (actual) => ({ ...(await actual<object>()), searchConversations: vi.fn() }));
vi.mock('@/hooks/usePreferences', () => ({ usePreferences: () => ({ data: undefined, isLoading: false }) }));
vi.mock('../use-toast', () => ({ useToast: () => ({ toast: vi.fn() }), toast: vi.fn() }));
vi.mock('@/hooks/useBots', async (actual) => {
  const bot = (name: string, more = {}) => ({ bot_id: name, name, handle: name.toLowerCase(), settings: {}, thread_id: `chat-${name}`, ...more });
  const data = [bot('Sage'), bot('Quill'), bot('Team', { shared: { workspace_id: 'ws-s', workspace_name: 'Desk', may_edit: false } })];
  return { ...(await actual<object>()), useBots: () => (api.botsPending ? { data: undefined, isPending: true, enabled: true } : { data, isPending: false, enabled: api.botsOn }), useBotThreads: () => ({ data: { threads: api.botThreads }, isLoading: false }) };
});
vi.mock('@/hooks/useSharedWorkspaces', async (actual) => ({
  ...(await actual<object>()),
  useSharedWorkspaces: () => api.shared,
  useSharedWorkspaceIds: () => {
    const { enabled, data, isError } = api.shared as { enabled: boolean; data?: { workspaces: { workspace: { workspace_id: string } }[] }; isError: boolean };
    const read = !enabled || !!data;
    return { ids: read ? new Set(data?.workspaces.map((w) => w.workspace.workspace_id)) : undefined, pending: !read && !isError };
  },
  useSharedEntry: (id: string | null) => (id === 'ws-s' ? { workspace: { workspace_id: 'ws-s' }, capabilities: {} } : null),
}));

vi.mock('@/hooks/useFeatures', async (actual) => ({
  ...(await actual<object>()),
  useFeatureEnabled: (key: string) => api.features.includes(key),
}));

const thread = (id: string, title: string, day: number, more = {}) => ({
  thread_id: id, title, handle: `${title.toLowerCase().replace(/ /g, '-')}-4821`, workspace_id: 'ws-1', updated_at: `2026-12-${10 + day}T00:00:00Z`, ...more,
});

function open(props: Partial<ChatInputProps> = {}, typed = '@', client = new QueryClient({ defaultOptions: { queries: { retry: false } } })) {
  const onSend = vi.fn<ChatInputProps['onSend']>();
  const tree = (more: Partial<ChatInputProps>) => (
    <QueryClientProvider client={client}>
      <MemoryRouter><ChatInput onSend={onSend} selectedWorkspaceId="ws-1" {...props} {...more} /></MemoryRouter>
    </QueryClientProvider>
  );
  const view = render(tree({}));
  const box = document.querySelector('textarea')!;
  const type = (value: string) => fireEvent.change(box, { target: { value, selectionStart: value.length } });
  type(typed);
  return { box, type, onSend, rerender: (more: Partial<ChatInputProps>) => view.rerender(tree(more)) };
}

const listed = () => Array.from(document.querySelectorAll('.mention-autocomplete [role="group"]')).map((group) => [
  group.getAttribute('aria-label'), Array.from(group.querySelectorAll('.file-name')).map((el) => el.textContent),
]);

beforeEach(() => {
  Element.prototype.scrollIntoView = vi.fn();
  vi.clearAllMocks();
  vi.mocked(searchConversations).mockResolvedValue({ threads: [], turns: [], files: [], next_cursor: { threads: null, turns: null, files: null }, failed: [] });
  api.shared = { enabled: false, data: undefined, isError: false };
  api.botsPending = false;
  api.botsOn = true;
  api.byWorkspace = [thread('t1', 'Old here', 1), thread('t2', 'New here', 4), thread('self', 'This one', 9)];
  api.recent = [thread('t2', 'New here', 4), thread('t3', 'Launch plan', 8, { workspace_id: 'ws-2' })];
  api.botThreads = [thread('t4', 'Digest', 2)];
  api.features = [];
});

describe('ChatInput: the @ menu', () => {
  it("lists the workspace's threads, then recent ones, then the person's bots, and never this thread", async () => {
    open({ threadId: 'self' });
    await waitFor(() => expect(listed()).toEqual([
      ['In this workspace', ['New here', 'Old here']], ['Recent threads', ['Launch plan']], ['Bots', ['Quill', 'Sage']],
    ]));
  });

  it("lists the bot's threads first in its chat, and not the bot", async () => {
    open({ threadId: 'chat-Sage' });
    await waitFor(() => expect(listed()).toEqual([
      ["Sage's threads", ['Digest']], ['Recent threads', ['Launch plan', 'New here']], ['Bots', ['Quill']],
    ]));
  });

  it('offers no bot once the feature is off, though their list is still cached', async () => {
    api.botsOn = false;
    open({ threadId: 'self' });
    await waitFor(() => expect(listed()).toEqual([['In this workspace', ['New here', 'Old here']], ['Recent threads', ['Launch plan']]]));
  });

  it('has no group of its own for the Chief of Staff', async () => {
    open({ inHome: true });
    await waitFor(() => expect(listed()).toEqual([['Recent threads', ['Launch plan', 'New here']], ['Bots', ['Quill', 'Sage']]]));
  });

  it('offers only the threads members share in a shared workspace', async () => {
    api.shared = { enabled: true, isError: false, data: { workspaces: [{ workspace: { workspace_id: 'ws-s' } }] } };
    api.byWorkspace = [
      thread('s1', 'Team notes', 1, { workspace_id: 'ws-s', shared: { shared_with_workspace: true } }),
      thread('s2', 'My draft', 2, { workspace_id: 'ws-s', shared: { shared_with_workspace: false } }),
    ];
    open({ selectedWorkspaceId: 'ws-s' });
    await waitFor(() => expect(listed()).toEqual([['In this workspace', ['Team notes']]]));
  });

  it("sends a member's thread by its id, since its handle may name one of the reader's own", async () => {
    api.shared = { enabled: true, isError: false, data: { workspaces: [{ workspace: { workspace_id: 'ws-s' } }] } };
    api.byWorkspace = [thread('s1', 'Team notes', 1, { workspace_id: 'ws-s', shared: { shared_with_workspace: true } })];
    const { box, onSend } = open({ selectedWorkspaceId: 'ws-s' });
    await screen.findByText('Team notes');
    fireEvent.keyDown(box, { key: 'Enter' });
    expect(words(box.value)).toBe('Team notes ');
    fireEvent.keyDown(box, { key: 'Enter' });
    expect(onSend.mock.calls[0][0].message).toBe('[Team notes](/chat/t/s1) ');
  });

  it.each([['is still read', false], ['could not be read', true]])('offers nothing personal while whether the workspace is shared %s', async (_, isError) => {
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    client.setQueryData(recentThreadsQuery(50).queryKey, { threads: [thread('t9', 'Secret', 9, { workspace_id: 'ws-2' })] } as never);
    api.shared = { enabled: true, data: undefined, isError };
    api.byWorkspace = [thread('s1', 'Team notes', 1, { workspace_id: 'ws-s', shared: { shared_with_workspace: true } })];
    open({ selectedWorkspaceId: 'ws-s' }, '@', client);
    await waitFor(() => expect(listed()).toEqual([['In this workspace', ['Team notes']]]));
  });

  it("keeps a thread's title from a shared workspace its draft came to", async () => {
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    const { box, onSend, rerender } = open({}, 'Compare with @launch', client);
    await screen.findByText('Launch plan');
    fireEvent.keyDown(box, { key: 'Enter' });
    api.shared = { enabled: true, isError: false, data: { workspaces: [{ workspace: { workspace_id: 'ws-s' } }] } };
    rerender({ selectedWorkspaceId: 'ws-s' });
    fireEvent.keyDown(box, { key: 'Enter' });
    expect(onSend.mock.calls[0][0].message).toBe('Compare with @launch-plan-4821 ');
  });

  it("leaves a shared workspace's threads out everywhere else", async () => {
    api.shared = { enabled: true, isError: false, data: { workspaces: [{ workspace: { workspace_id: 'ws-s' } }] } };
    api.recent = [thread('s1', 'Team notes', 9, { workspace_id: 'ws-s' }), thread('t3', 'Launch plan', 8, { workspace_id: 'ws-2' })];
    open();
    await waitFor(() => expect(listed()[1]).toEqual(['Recent threads', ['Launch plan']]));
  });

  it('leaves them out before the list of shared workspaces is read', async () => {
    api.shared = { enabled: true, data: undefined, isError: false };
    api.recent = [thread('s1', 'Team notes', 9, { workspace_id: 'ws-s', shared: { shared_with_workspace: true } }), thread('t3', 'Launch plan', 8, { workspace_id: 'ws-2' })];
    open({ inHome: true });
    await waitFor(() => expect(listed()[0]).toEqual(['Recent threads', ['Launch plan']]));
  });

  it('sends a picked thread as a link to it, showing its title in the draft', async () => {
    const { box, onSend } = open({}, 'Compare with @launch');
    await screen.findByText('Launch plan');
    fireEvent.keyDown(box, { key: 'Enter' });
    expect(words(box.value)).toBe('Compare with Launch plan ');
    expect(document.querySelector('.draft-token-chip svg')).toBeInTheDocument();
    expect(document.querySelector('.mention-autocomplete:not([inert])')).toBeNull();
    fireEvent.keyDown(box, { key: 'Enter' });
    expect(onSend.mock.calls[0][0]).toMatchObject({
      message: 'Compare with [Launch plan](/chat/t/launch-plan-4821) ',
      mentions: [{ kind: 'thread', ref: 'launch-plan-4821', title: 'Launch plan', workspaceId: 'ws-2' }],
    });
  });

  it('is one mention when its thread is picked again', async () => {
    const { box, type, onSend } = open({}, '@launch');
    await screen.findByText('Launch plan');
    fireEvent.keyDown(box, { key: 'Enter' });
    type(`${box.value}and @launch`);
    await waitFor(() => expect(listed().flat(2)).toContain('Launch plan'));
    fireEvent.keyDown(box, { key: 'Enter' });
    expect(words(box.value)).toBe('Launch plan and Launch plan ');
    fireEvent.keyDown(box, { key: 'Enter' });
    expect(onSend.mock.calls[0][0].message).toBe('[Launch plan](/chat/t/launch-plan-4821) and [Launch plan](/chat/t/launch-plan-4821) ');
  });

  it('holds two threads of one title apart, and frees the words of one deleted', async () => {
    api.byWorkspace = [thread('p1', 'Plan', 1), thread('p2', 'Plan', 4, { handle: 'plan-7310' })];
    api.recent = [];
    const { box, type, onSend } = open({}, '@plan');
    await screen.findAllByText('Plan');
    fireEvent.keyDown(box, { key: 'Enter' });
    type(`${box.value}and @plan`);
    await waitFor(() => expect(screen.getAllByRole('option')).toHaveLength(2));
    fireEvent.keyDown(box, { key: 'ArrowDown' });
    fireEvent.keyDown(box, { key: 'Enter' });
    expect(words(box.value)).toBe('Plan and Plan 2 ');
    box.setSelectionRange(0, 0);
    fireEvent.keyDown(box, { key: 'Delete' });
    expect(words(box.value)).toBe(' and Plan 2 ');
    fireEvent.keyDown(box, { key: 'Enter' });
    expect(onSend.mock.calls[0][0].message).toBe(' and [Plan](/chat/t/plan-4821) ');
  });

  it("shows a picked bot's name and sends its handle", async () => {
    const { box, onSend } = open({}, '@sag');
    await screen.findByText('Sage');
    fireEvent.keyDown(box, { key: 'Tab' });
    expect(words(box.value)).toBe('Sage ');
    fireEvent.keyDown(box, { key: 'Enter' });
    expect(onSend.mock.calls[0][0]).toMatchObject({ message: '@sage ', mentions: [{ kind: 'bot', handle: 'sage' }] });
  });

  it('tints the handle of a bot typed by hand', async () => {
    const { type } = open({}, '');
    type('ask @sage first');
    expect(document.querySelector('.draft-token')).toHaveTextContent('@sage');
  });

  /** A clipboard, and the copy, cut and paste that go through it. */
  const clipboard = () => {
    const kept: Record<string, string> = {};
    const clipboardData = { items: [], setData: (type: string, value: string) => { kept[type] = value; }, getData: (type: string) => kept[type] ?? '' };
    const over = (box: HTMLTextAreaElement, start: number, end: number) => { box.focus(); box.setSelectionRange(start, end); };
    return {
      kept,
      cut: (box: HTMLTextAreaElement) => { over(box, 0, box.value.length); fireEvent.cut(box, { clipboardData }); },
      paste: (box: HTMLTextAreaElement, start = box.value.length, end = start) => { over(box, start, end); fireEvent.paste(box, { clipboardData }); },
    };
  };
  const pickPlan = async (handle: string) => {
    api.byWorkspace = [thread(handle, 'Plan', 1, { handle })];
    api.recent = [];
    const view = open({}, '@plan');
    await screen.findAllByText('Plan');
    fireEvent.keyDown(view.box, { key: 'Enter' });
    return view;
  };

  it('keeps what a chip names when it is cut and pasted, beside another of that title', async () => {
    const clip = clipboard();
    const first = await pickPlan('plan-4821');
    clip.cut(first.box);
    expect(first.box.value).toBe('');
    expect(clip.kept['text/plain']).toBe('[Plan](/chat/t/plan-4821) ');
    cleanup();

    const { box, onSend } = await pickPlan('plan-7310');
    clip.paste(box);
    expect(words(box.value)).toBe('Plan Plan 2 ');
    fireEvent.keyDown(box, { key: 'Enter' });
    expect(onSend.mock.calls[0][0].message).toBe('[Plan](/chat/t/plan-7310) [Plan](/chat/t/plan-4821) ');
  });

  it('puts a pasted chip in the place of the one selected, words after it included', async () => {
    const clip = clipboard();
    const first = await pickPlan('plan-4821');
    clip.cut(first.box);
    clip.paste(first.box);
    expect(words(first.box.value)).toBe('Plan ');
    clip.paste(first.box, 0, first.box.value.length);
    fireEvent.keyDown(first.box, { key: 'Enter' });
    expect(first.onSend.mock.calls[0][0].message).toBe('[Plan](/chat/t/plan-4821) ');
  });

  it('restores the thread a deleted chip named, though its namesake was pasted since', async () => {
    const clip = clipboard();
    const other = await pickPlan('plan-7310');
    clip.cut(other.box);
    cleanup();

    const { box, onSend } = await pickPlan('plan-4821');
    const before = box.value;
    fireEvent.keyDown(box, { key: 'Backspace' });
    clip.paste(box);
    expect(words(box.value)).toBe('Plan ');
    // The browser hands back the text it had, a diff of which would cut into the token.
    fireEvent.input(box, { target: { value: before }, inputType: 'historyUndo' });
    expect(box.value).toBe(before);
    fireEvent.keyDown(box, { key: 'Enter' });
    expect(onSend.mock.calls[0][0].message).toBe('[Plan](/chat/t/plan-4821) ');
  });

  it('pastes a long quote as the quote it was, though its words alone would be a pasted card', async () => {
    const quote = { kind: 'quote', snippet: 'Revenue grew. '.repeat(200), from: { kind: 'message', speaker: 'Agent' } } as const;
    const token = quoteToken(quote.snippet, []);
    const clip = clipboard();
    copyDraft({ setData: (type: string, value: string) => { clip.kept[type] = value; } } as unknown as DataTransfer, token, [{ ...quote, token }]);
    const { box, onSend } = open({}, '');
    clip.paste(box);
    expect(words(box.value)).toMatch(/^Revenue grew/);
    fireEvent.keyDown(box, { key: 'Enter' });
    expect(onSend.mock.calls[0][0].message).toMatch(/^<quote source="Agent">/);
  });

  it('sends a thread pasted over a command its title names, and does not run the command', async () => {
    const onAction = vi.fn();
    const { box, onSend } = open({ onAction }, '/comp');
    await waitFor(() => expect(document.querySelector('.slash-cmd-name')).toHaveTextContent('/compact'));
    fireEvent.mouseDown(document.querySelector('.slash-cmd-name')!.closest('.mention-autocomplete-item')!);
    await waitFor(() => expect(box.value).toContain('/compact'));
    const mention = threadMention({ ref: 'how-to-4821', title: 'How to /compact' }, []);
    const clip = clipboard();
    copyDraft({ setData: (kind: string, value: string) => { clip.kept[kind] = value; } } as unknown as DataTransfer, mention.token, [mention]);
    clip.paste(box, 0, box.value.length);
    fireEvent.keyDown(box, { key: 'Enter' });
    expect(onAction).not.toHaveBeenCalled();
    expect(onSend.mock.calls[0][0].message).toBe('[How to /compact](/chat/t/how-to-4821)');
  });

  it('sends a mention that comes first in a side question', async () => {
    const sent = vi.fn();
    const { box } = open({ onSideChat: (take) => sent(take()) }, '/btw @sag');
    await screen.findByText('Sage');
    fireEvent.keyDown(box, { key: 'Enter' });
    fireEvent.keyDown(box, { key: 'Enter' });
    expect(sent.mock.calls[0][0].message).toBe('@sage ');
  });

  it('takes a chip out whole with one Backspace', async () => {
    const { box } = open({}, 'ask @sag');
    await screen.findByText('Sage');
    fireEvent.keyDown(box, { key: 'Enter' });
    fireEvent.keyDown(box, { key: 'Backspace' });
    expect(box.value).toBe('ask ');
  });

  it('finds an older thread through the search', async () => {
    vi.mocked(searchConversations).mockResolvedValue({
      threads: [{ thread_id: 'old', title: 'Embargo dates', handle: 'embargo-dates-1200', workspace_id: 'ws-2', workspace_name: 'Launch', automation_name: null, updated_at: '2026-01-01T00:00:00Z', is_pinned: false, has_title: true, match: [] }],
      turns: [], files: [], next_cursor: { threads: null, turns: null, files: null }, failed: [],
    });
    open({}, '@embargo-da');
    expect(await screen.findByText('Embargo dates')).toBeInTheDocument();
    expect(vi.mocked(searchConversations).mock.calls.map(([asked]) => asked.q)).toEqual(['embargo-da', 'embargo da']);
  });

  it('names an untitled thread it found as its list would, not by the Markdown of its first message', async () => {
    vi.mocked(searchConversations).mockResolvedValue({
      threads: [{ thread_id: 'old', title: 'Compare [Embargo dates](/chat/t/embargo-dates-1200)', handle: 'thread-1300', workspace_id: 'ws-2', workspace_name: 'Launch', automation_name: null, updated_at: '2026-01-01T00:00:00Z', is_pinned: false, has_title: false, match: [] }],
      turns: [], files: [], next_cursor: { threads: null, turns: null, files: null }, failed: [],
    });
    open({}, '@embargo');
    expect(await screen.findByText('Compare Embargo dates')).toBeInTheDocument();
  });

  it('tells a screen reader which row Enter takes', async () => {
    const { box } = open({ threadId: 'self' });
    await waitFor(() => expect(screen.getAllByRole('option').length).toBeGreaterThan(3));
    const chosen = () => document.getElementById(box.getAttribute('aria-activedescendant')!);
    expect(box).toHaveAttribute('aria-controls', screen.getByRole('listbox').id);
    expect(chosen()).toHaveTextContent('New here');
    expect(chosen()).toHaveAttribute('aria-selected', 'true');
    fireEvent.keyDown(box, { key: 'ArrowUp' });
    expect(chosen()).toHaveTextContent('@sage');
    fireEvent.keyDown(box, { key: 'Escape' });
    expect(box).not.toHaveAttribute('aria-activedescendant');
  });

  it('points at the menu that opened, not the one still closing', async () => {
    const { box, type } = open();
    await screen.findByText('New here');
    const before = box.getAttribute('aria-controls');
    type('/');
    expect(box.getAttribute('aria-controls')).toBeTruthy();
    expect(box.getAttribute('aria-controls')).not.toBe(before);
  });

  it('finds a thread by a handle it had before a rename', async () => {
    const none = { threads: [], turns: [], files: [], next_cursor: { threads: null, turns: null, files: null }, failed: [] };
    vi.mocked(searchConversations).mockImplementation(async ({ q }) => (q === 'old-name-7310' ? {
      ...none,
      threads: [{ thread_id: 'old', title: 'Embargo dates', handle: 'embargo-dates-1200', workspace_id: 'ws-2', workspace_name: 'Launch', automation_name: null, updated_at: '2026-01-01T00:00:00Z', is_pinned: false, has_title: true, match: [] }],
    } : none));
    open({}, '@old-name-7310');
    expect(await screen.findByText('Embargo dates')).toBeInTheDocument();
  });

  it('does not take a longer handle for the one typed', async () => {
    const longer = { thread_id: 'p5', title: 'Budget', handle: 'plan-12345', workspace_id: 'ws-1', workspace_name: 'Here', automation_name: null, updated_at: '2026-12-27T00:00:00Z', is_pinned: false, has_title: true, match: [] };
    vi.mocked(searchConversations).mockResolvedValue({
      threads: [longer, { ...longer, thread_id: 'p4', title: 'Rates', handle: 'plan-1234', workspace_id: 'ws-2', updated_at: '2026-01-01T00:00:00Z' }],
      turns: [], files: [], next_cursor: { threads: null, turns: null, files: null }, failed: [],
    });
    const { box } = open({}, '@plan-1234');
    await screen.findByText('Rates');
    fireEvent.keyDown(box, { key: 'Enter' });
    expect(words(box.value)).toBe('Rates ');
  });

  it('holds Enter while the bots load', async () => {
    api.botsPending = true;
    const { box, onSend } = open({}, 'ask @sage');
    await waitFor(() => expect(searchConversations).toHaveBeenCalled());
    await act(async () => {});
    fireEvent.keyDown(box, { key: 'Enter' });
    expect(onSend).not.toHaveBeenCalled();
  });

  it('still sends on Enter when an @ word names nothing', async () => {
    const { box, onSend } = open({}, 'mail bob @zzz');
    // The search may still find it.
    fireEvent.keyDown(box, { key: 'Enter' });
    expect(onSend).not.toHaveBeenCalled();
    await screen.findByText('No matching threads or bots');
    fireEvent.keyDown(box, { key: 'Enter' });
    expect(onSend).toHaveBeenCalledTimes(1);
  });
});

describe('ChatInput: the @ menu with file_mentions on', () => {
  const files = ['work/a.py', 'data/prices.csv', 'results/report.md', 'notes.md'];
  beforeEach(() => { api.features = ['file_mentions']; });

  it('lists the files alone, asking for no threads', async () => {
    const { box } = open({ files });
    expect(listed()).toEqual([['Files', ['notes.md', 'report.md', 'prices.csv', 'a.py']]]);
    expect(box.placeholder).toBe('Type / for skills, @ for files');
    expect(vi.mocked(getRecentThreads)).not.toHaveBeenCalled();
    expect(vi.mocked(getWorkspaceThreads)).not.toHaveBeenCalled();
  });

  it('finds a thread and a bot by handle, never by title alone', async () => {
    api.byWorkspace = [thread('t1', 'Sales sync', 1), thread('t2', 'Weekly sales', 4)];
    open({ files: ['sales.csv'] }, '@sa');
    await waitFor(() => expect(listed()).toEqual([
      ['Files', ['sales.csv']], ['Bots', ['Sage']], ['In this workspace', ['Sales sync']],
    ]));
  });

  it('puts what a whole handle names above the files', async () => {
    const { box } = open({ files: ['sage/notes.md'] }, '@sage');
    await waitFor(() => expect(listed()[0]).toEqual(['Bots', ['Sage']]));
    fireEvent.keyDown(box, { key: 'Enter' });
    expect(words(box.value)).toBe('Sage ');
  });

  it('waits for the thread of a whole handle before it takes a file', async () => {
    let answer: (found: Awaited<ReturnType<typeof searchConversations>>) => void = () => {};
    vi.mocked(searchConversations).mockReturnValue(new Promise((resolve) => { answer = resolve; }));
    const { box } = open({ files: ['old-plan-1200.pdf'] }, '@old-plan-1200');
    fireEvent.keyDown(box, { key: 'Enter' });
    expect(box.value).toBe('@old-plan-1200');
    await waitFor(() => expect(searchConversations).toHaveBeenCalled());
    answer({
      threads: [{ thread_id: 'old', title: 'Old plan', handle: 'old-plan-1200', workspace_id: 'ws-2', workspace_name: 'Launch', automation_name: null, updated_at: '2026-01-01T00:00:00Z', is_pinned: false, has_title: true, match: [] }],
      turns: [], files: [], next_cursor: { threads: null, turns: null, files: null }, failed: [],
    });
    await screen.findByText('Old plan');
    fireEvent.keyDown(box, { key: 'Enter' });
    expect(words(box.value)).toBe('Old plan ');
  });

  it('takes no file while a bot of that handle may still come', async () => {
    api.botsPending = true;
    const { box } = open({ files: ['sage/notes.md'] }, '@sage');
    await screen.findByText('notes.md');
    fireEvent.keyDown(box, { key: 'Enter' });
    expect(box.value).toBe('@sage');
    fireEvent.keyDown(box, { key: 'ArrowDown' });
    fireEvent.keyDown(box, { key: 'Enter' });
    expect(box.value).toBe('@sage/notes.md ');
  });

  it('sends a picked file as its path', () => {
    const { box, onSend } = open({ files }, 'Read @REP');
    fireEvent.keyDown(box, { key: 'Enter' });
    expect(box.value).toBe('Read @results/report.md ');
    fireEvent.keyDown(box, { key: 'Enter' });
    expect(onSend.mock.calls[0][0]).toMatchObject({
      message: 'Read @results/report.md ', mentions: [{ kind: 'file', path: 'results/report.md' }],
    });
  });

  it('holds Enter while the files load', () => {
    const { box, onSend } = open({ files: null }, 'Read @rep');
    expect(screen.getByText('Searching…')).toBeInTheDocument();
    fireEvent.keyDown(box, { key: 'Enter' });
    expect(onSend).not.toHaveBeenCalled();
  });

  it('takes no thread while a file may still come', async () => {
    const { box, type, rerender } = open({ files: null }, '@new-h');
    await waitFor(() => expect(getRecentThreads).toHaveBeenCalled());
    await act(async () => { await new Promise((done) => setTimeout(done, 20)); });
    expect(screen.getByText('Searching…')).toBeInTheDocument();
    fireEvent.keyDown(box, { key: 'Enter' });
    expect(box.value).toBe('@new-h');
    type('@new-here-4821');
    expect(listed()).toEqual([['In this workspace', ['New here']]]);
    type('@new-h');
    rerender({ files: ['new-hires.csv'] });
    expect(listed()[0]).toEqual(['Files', ['new-hires.csv']]);
  });

  it('says there are none where the composer has no files', () => {
    open();
    expect(screen.getByText('No files available')).toBeInTheDocument();
  });
});
