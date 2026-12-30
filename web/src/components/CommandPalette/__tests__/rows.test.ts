// @vitest-environment node
import { describe, expect, it, vi } from 'vitest';
import type { SearchFileHit, SearchThreadHit, SearchTurnHit } from '@/api/search';
import type { LinkOpens } from '@/api/linkOpens';
import type { Thread } from '@/types/api';
import { formatQuoteBlock } from '@/components/ui/chat-input.wire';
import { askRow, fileRow, foundOf, sharedLinkRow, threadOfHit, threadOfList, threadRow, turnRow, type LinkRead, type Verbs } from '../rows';
import type { PaletteAction } from '../types';

const verbs = (extra: Partial<Verbs> = {}): Verbs => ({
  t: (key, options) => (options ? `${key}:${JSON.stringify(options)}` : key),
  workspaceName: (id, given = '') => (id === 'home' ? 'Chief of Staff' : given || `ws ${id}`),
  isHome: (id) => id === 'home',
  when: (iso) => (iso ? `at ${iso}` : ''),
  newWork: { workspaceId: 'ws', pending: false, canStartThread: true, where: 'Analyst in Semis' },
  openThread: vi.fn(),
  openFound: vi.fn(),
  newThread: vi.fn(),
  openFile: vi.fn(),
  openPlace: vi.fn(),
  saveShared: vi.fn(),
  go: vi.fn(),
  copy: vi.fn(),
  openInNewTab: vi.fn(),
  renameThread: vi.fn(),
  pinThread: vi.fn(),
  archiveThread: vi.fn(),
  unarchiveThread: vi.fn(),
  ...extra,
});
const ids = (actions: PaletteAction[]) => actions.map((action) => action.id);
const run = (action: PaletteAction) => (action.effect === 'run' ? action.run() : undefined);

const threadHit = (extra: Partial<SearchThreadHit> = {}): SearchThreadHit => ({
  thread_id: 'a',
  title: 'NVDA margins',
  workspace_id: 'ws',
  workspace_name: 'Semis',
  automation_name: null,
  updated_at: '2026-11-08',
  is_pinned: false,
  has_title: true,
  match: [[5, 12]],
  ...extra,
});
const turnHit = (extra: Partial<SearchTurnHit> = {}): SearchTurnHit => ({
  thread_id: 't1',
  thread_title: 'NVDA Q3 preview',
  workspace_id: 'ws',
  workspace_name: 'Semis',
  turn_index: 4,
  side: 'agent',
  snippet: 'gross margin held at 75%',
  matches: [[6, 12]],
  turn_at: '2026-11-07',
  is_pinned: false,
  has_title: true,
  ...extra,
});
const fileHit = (path: string, match: SearchFileHit['match'] = []): SearchFileHit => ({
  workspace_id: 'ws',
  workspace_name: 'Semis',
  path,
  name: path.split('/').pop() ?? path,
  size: 1200,
  modified_at: '2026-11-07',
  match,
});

describe('threadRow', () => {
  it('builds the same row from the server’s hit, bolding its spans, as from the app’s list', () => {
    const v = verbs();
    const fromHit = threadRow(threadOfHit(threadHit(), v), v);
    expect(fromHit).toMatchObject({
      id: 'thread:a',
      title: 'NVDA margins',
      spans: [[5, 12]],
      meta: 'Semis · at 2026-11-08',
      preview: { kind: 'thread', threadId: 'a' },
      place: { kind: 'thread', threadId: 'a', workspaceId: 'ws', title: 'NVDA margins' },
    });
    const thread = { thread_id: 'a', title: 'NVDA margins', workspace_id: 'ws', updated_at: '2026-11-08' } as Thread;
    const fromList = threadRow(threadOfList(thread, v), v);
    expect(fromList.id).toBe(fromHit.id);
    expect(fromList.meta).toBe('ws ws · at 2026-11-08');
    expect(ids(fromList.actions)).toEqual(['open', 'new-tab', 'copy-link', 'rename', 'pin', 'archive']);
  });

  it('names an automation’s thread by its automation, and a thread with no title as untitled', () => {
    const v = verbs();
    expect(threadRow(threadOfHit(threadHit({ automation_name: 'Daily brief' }), v), v).meta).toBe('Daily brief · at 2026-11-08');
    expect(threadRow(threadOfHit(threadHit({ title: '' }), v), v)).toMatchObject({ title: 'commandPalette:palette.untitledThread', spans: undefined });
  });

  it('offers no new tab in the desktop shell', () => {
    const v = verbs({ openInNewTab: null });
    expect(ids(threadRow(threadOfHit(threadHit(), v), v).actions)).toEqual(['open', 'copy-link', 'rename', 'pin', 'archive']);
  });

  it('offers Pin to top on a thread that is not pinned, and Unpin on one that is, with its pin on the row', () => {
    const v = verbs();
    const pin = (row: { actions: PaletteAction[] }) => row.actions.find((action) => action.id === 'pin')!;
    const loose = threadRow(threadOfHit(threadHit(), v), v);
    expect(loose.pinned).toBeUndefined();
    expect(pin(loose)).toMatchObject({ label: 'nav.pinToTop', effect: 'run' });
    run(pin(loose));
    expect(v.pinThread).toHaveBeenCalledWith(expect.objectContaining({ threadId: 'a', workspaceId: 'ws', pinned: false }), true);

    const pinned = threadRow(threadOfHit(threadHit({ is_pinned: true }), v), v);
    expect(pinned.pinned).toBe(true);
    expect(pin(pinned).label).toBe('nav.unpinThread');
    expect(pin(pinned).icon).not.toBe(pin(loose).icon);
    run(pin(pinned));
    expect(v.pinThread).toHaveBeenLastCalledWith(expect.objectContaining({ threadId: 'a' }), false);

    // The app's own list carries the pin too.
    const listed = { thread_id: 'a', title: 'NVDA margins', workspace_id: 'ws', updated_at: '2026-11-08', is_pinned: true } as Thread;
    expect(pin(threadRow(threadOfList(listed, v), v)).label).toBe('nav.unpinThread');
  });

  it('renames the thread in the field, starting from the words its row shows, and archives it', () => {
    const v = verbs();
    const row = threadRow(threadOfHit(threadHit(), v), v);
    const rename = row.actions.find((action) => action.id === 'rename')!;
    expect(rename).toMatchObject({ label: 'nav.renameThread', effect: 'edit', value: 'NVDA margins' });
    if (rename.effect === 'edit') rename.save('NVDA gross margins');
    expect(v.renameThread).toHaveBeenCalledWith(expect.objectContaining({ threadId: 'a', savedTitle: 'NVDA margins' }), 'NVDA gross margins');
    run(row.actions.find((action) => action.id === 'archive')!);
    expect(v.archiveThread).toHaveBeenCalledWith(expect.objectContaining({ threadId: 'a', workspaceId: 'ws' }));
  });

  it('starts an untitled hit’s rename from its first message’s words, not the message as sent', () => {
    const v = verbs();
    const sent = `margins? ${formatQuoteBlock({ kind: 'quote', snippet: 'NVDA held 75%', reply: 'why', from: { kind: 'message', speaker: 'Analyst' } })}`;
    const rename = (row: { actions: PaletteAction[] }) => row.actions.find((action) => action.id === 'rename')!;
    expect(rename(threadRow(threadOfHit(threadHit({ title: sent, has_title: false }), v), v))).toMatchObject({ value: 'margins? why' });
    expect(rename(turnRow(turnHit({ thread_title: sent, has_title: false }), ['margin'], v))).toMatchObject({ value: 'margins? why' });
    // A title of its own is taken as it is.
    expect(rename(threadRow(threadOfHit(threadHit({ title: 'NVDA <b>margins</b>' }), v), v))).toMatchObject({ value: 'NVDA <b>margins</b>' });
  });

  it('keeps an untitled thread untitled behind the first words its row shows, so a refused rename never saves them as its title', () => {
    const v = verbs();
    const listed = { thread_id: 'a', title: '', first_query_content: 'how did NVDA margins hold', workspace_id: 'ws', updated_at: '2026-11-08' } as Thread;
    expect(threadOfList(listed, v)).toMatchObject({ title: 'how did NVDA margins hold', savedTitle: '' });
    expect(threadOfHit(threadHit({ title: 'how did NVDA margins hold', has_title: false }), v)).toMatchObject({ savedTitle: '' });
    expect(threadOfList({ ...listed, title: 'NVDA margins' }, v).savedTitle).toBe('NVDA margins');
  });
});

describe("a bot's threads", () => {
  const ada = { bot_id: 'b1', bot_role: 'conversation' } as const;
  const botName = (id: string) => (id === 'b1' ? 'Ada' : undefined);

  it("leads a bot's conversation with its name and offers none of the changes its bot keeps", () => {
    const v = verbs({ botName });
    const row = threadRow(threadOfHit(threadHit({ ...ada, title: 'Chat with the bot', match: [[0, 4]] }), v), v);
    expect(row).toMatchObject({ title: 'Ada', spans: undefined });
    expect(ids(row.actions)).toEqual(['open', 'new-tab', 'copy-link']);
    run(row.actions[0]);
    expect(v.openThread).toHaveBeenCalledWith('a', 'ws');
    const turn = turnRow(turnHit(ada), ['margin'], v);
    expect(turn.title).toBe('Ada');
    expect(ids(turn.actions)).toEqual(['open-at-turn', 'open-thread', 'new-tab', 'copy-link']);
  });

  it("says Bot where a bot's conversation is, not the Chief of Staff whose Home holds it", () => {
    const v = verbs({ botName });
    const home = { ...ada, workspace_id: 'home', workspace_name: 'Home' };
    expect(threadRow(threadOfHit(threadHit(home), v), v)).toMatchObject({ title: 'Ada', meta: 'commandPalette:palette.kind.bot · at 2026-11-08' });
    expect(turnRow(turnHit(home), ['margin'], v)).toMatchObject({ title: 'Ada', meta: 'commandPalette:palette.kind.bot · at 2026-11-07', detail: { label: 'Ada' } });
    // Without its bots at hand it is still a bot's, so still not the Chief of Staff's.
    expect(threadRow(threadOfHit(threadHit(home), verbs()), verbs()).meta).toBe('commandPalette:palette.kind.bot · at 2026-11-08');
    // Work it handed off sits in its workspace, and says so.
    expect(threadRow(threadOfHit(threadHit({ bot_id: 'b1', bot_role: 'work' }), v), v).meta).toBe('Semis · at 2026-11-08');
  });

  it('keeps its title without the bots at hand, and every action on work it handed off', () => {
    const v = verbs();
    expect(threadRow(threadOfHit(threadHit(ada), v), v)).toMatchObject({ title: 'NVDA margins', spans: [[5, 12]] });
    const work = threadRow(threadOfHit(threadHit({ bot_id: 'b1', bot_role: 'work' }), verbs({ botName })), v);
    expect(ids(work.actions)).toEqual(['open', 'new-tab', 'copy-link', 'rename', 'pin', 'archive']);
    const listed = { thread_id: 'a', title: 't', workspace_id: 'ws', updated_at: '2026-11-08', ...ada } as Thread;
    expect(ids(threadRow(threadOfList(listed, v), v).actions)).toEqual(['open', 'new-tab', 'copy-link']);
  });
});

describe('turnRow', () => {
  it('builds a two-line row: the thread, then who said the matched words; Tab searches that thread', () => {
    const v = verbs();
    const row = turnRow(turnHit(), ['margin'], v);
    expect(row).toMatchObject({
      id: 'turn:t1:4:agent',
      title: 'NVDA Q3 preview',
      meta: 'Semis · at 2026-11-07',
      detail: { label: 'agents.analyst', text: 'gross margin held at 75%', spans: [[6, 12]] },
      preview: { kind: 'turn', threadId: 't1', turnIndex: 4, side: 'agent' },
      place: { kind: 'thread', threadId: 't1' },
    });
    expect(ids(row.actions)).toEqual(['open-at-turn', 'open-thread', 'new-tab', 'copy-link', 'rename', 'pin', 'archive']);
    run(row.actions[0]);
    expect(v.openFound).toHaveBeenCalledWith(expect.objectContaining({ threadId: 't1', turn: 4, side: 'agent', words: 'margin' }), 'ws');
  });

  it('changes the thread it is in: renames it under its title, and pins, unpins and archives it', () => {
    const v = verbs();
    const loose = turnRow(turnHit(), ['margin'], v);
    const pinned = turnRow(turnHit({ is_pinned: true }), ['margin'], v);
    expect(loose.pinned).toBeUndefined();
    expect(pinned.pinned).toBe(true);
    const action = (row: typeof loose, id: string) => row.actions.find((a) => a.id === id)!;
    expect(action(loose, 'pin').label).toBe('nav.pinToTop');
    expect(action(pinned, 'pin').label).toBe('nav.unpinThread');
    expect(action(loose, 'rename')).toMatchObject({ effect: 'edit', value: 'NVDA Q3 preview' });
    run(action(pinned, 'pin'));
    expect(v.pinThread).toHaveBeenCalledWith(expect.objectContaining({ threadId: 't1' }), false);
    run(action(loose, 'archive'));
    expect(v.archiveThread).toHaveBeenCalledWith(expect.objectContaining({ threadId: 't1', workspaceId: 'ws' }));
  });

  it('leads with the matched words in its own thread’s search, who said them after', () => {
    const row = turnRow(turnHit({ side: 'user' }), ['margin'], verbs(), { inThread: true });
    expect(row).toMatchObject({ title: 'gross margin held at 75%', spans: [[6, 12]], meta: 'sharedWorkspace.youShort · at 2026-11-07' });
    expect(row.place).toBeUndefined();
    expect(row.detail).toBeUndefined();
  });

  it('names the Chief of Staff in Home, and keeps the same turn matched on both sides as two rows', () => {
    const home = turnRow(turnHit({ workspace_id: 'home', workspace_name: 'Home' }), ['margin'], verbs());
    expect(home.detail?.label).toBe('agents.chiefOfStaff');
    expect(home.meta).toBe('Chief of Staff · at 2026-11-07');
    expect(turnRow(turnHit({ side: 'user' }), ['margin'], verbs()).id).not.toBe(turnRow(turnHit(), ['margin'], verbs()).id);
  });
});

describe('fileRow', () => {
  it('bolds the name where the path matched it, and names its folder and workspace', () => {
    // "res" in the folder, "marg" in the name, and a span that crosses the last slash.
    const row = fileRow(fileHit('results/nvda_margins.md', [[0, 3], [6, 9], [13, 17]]), verbs());
    expect(row).toMatchObject({ id: 'file:ws:results/nvda_margins.md', title: 'nvda_margins.md', meta: 'results · Semis' });
    expect(row.spans).toEqual([[0, 1], [5, 9]]);
    expect(ids(row.actions)).toEqual(['open', 'new-tab', 'copy-path']);
  });

  it('names only the workspace for a file at the folder root, unbolded when only the folder matched', () => {
    expect(fileRow(fileHit('notes.md'), verbs())).toMatchObject({ title: 'notes.md', meta: 'Semis', spans: undefined });
    expect(fileRow(fileHit('results/a.md', [[0, 7]]), verbs()).spans).toBeUndefined();
  });
});

describe('askRow', () => {
  it('asks nothing with no words', () => {
    expect(askRow(null, '  ', verbs())).toBeNull();
  });

  it('hands the words to where new work goes, waiting on that place', () => {
    const v = verbs();
    const row = askRow(null, ' margins ', v);
    expect(row).toMatchObject({ id: 'ask', accent: true, meta: 'Analyst in Semis' });
    expect(row?.actions[0]).not.toHaveProperty('pending');
    run(row!.actions[0]);
    expect(v.newThread).toHaveBeenCalledWith(undefined, { message: 'margins' });
    const unread = askRow(null, 'margins', verbs({ newWork: { ...v.newWork, pending: true } }));
    expect(unread?.actions[0]).toMatchObject({ effect: 'run', pending: true });
  });

  it('in a place, drafts to its agent unsent: a new thread in the workspace, or the thread’s own composer', () => {
    const v = verbs();
    const inWorkspace = askRow({ kind: 'workspace', workspaceId: 'ws', name: 'Semis' }, 'capex', v);
    expect(inWorkspace?.meta).toBe('palette.analystIn:{"workspace":"Semis"}');
    run(inWorkspace!.actions[0]);
    expect(v.newThread).toHaveBeenCalledWith('ws', { message: 'capex' });

    const inThread = askRow({ kind: 'thread', threadId: 't1', workspaceId: 'home', title: 'Brief' }, 'again', v);
    expect(inThread?.meta).toBe('commandPalette:palette.inThisThread:{"agent":"agents.chiefOfStaff"}');
    expect(inThread?.actions[0]).not.toHaveProperty('pending');
    run(inThread!.actions[0]);
    expect(v.openThread).toHaveBeenCalledWith('t1', 'home', { draftMessage: 'again' });
  });
});

describe('what else a search finds', () => {
  const openAt = (hit: SearchTurnHit) => {
    const v = verbs();
    const row = turnRow(hit, ['margin'], v);
    run(row.actions[0]);
    return { row, v, found: vi.mocked(v.openFound).mock.lastCall![0] };
  };

  it('opens a subagent’s report in its transcript, and a colleague’s message or question as theirs', () => {
    const task = openAt(turnHit({ source: 'task', task_id: 'k1', task_name: 'Check margins' }));
    expect(task.found).toMatchObject({ threadId: 't1', taskId: 'k1' });
    expect(task.row.detail?.label).toBe('commandPalette:palette.subagent');
    expect(task.row.preview).toMatchObject({ kind: 'turn', taskId: 'k1' });

    const post = openAt(turnHit({ source: 'post', post_id: 'p1', side: 'agent', author: { name: 'Mei' } }));
    expect(post.found).toMatchObject({ postId: 'p1' });
    expect(post.row.detail?.label).toBe('Mei');
    expect(openAt(turnHit({ side: 'user', author: { name: null } })).row.detail?.label).toBe('sharedWorkspace.someone');
    expect(openAt(turnHit({ side: 'agent', author: { name: 'Mei' } })).row.detail?.label).not.toBe('Mei');
    expect(openAt(turnHit({ source: 'post', post_id: 'p2', side: 'user', author: null })).row.detail?.label).toBe('sharedWorkspace.youShort');
  });

  it('opens a side chat beside its thread, and offers nothing that would change it as a thread', () => {
    const { row, found, v } = openAt(turnHit({ side_chat_of: 'parent' }));
    expect(found).toMatchObject({ threadId: 't1', sideChatOf: 'parent' });
    expect(ids(row.actions)).toEqual(['open-at-turn', 'open-thread', 'new-tab', 'copy-link']);
    expect(row.place).toBeUndefined();
    run(row.actions[1]);
    expect(v.openThread).toHaveBeenCalledWith('parent', 'ws');
  });

  it('says a thread is archived, and brings it back', () => {
    const v = verbs();
    const row = threadRow(threadOfHit(threadHit({ archived: true }), v), v);
    expect(row.meta).toBe('thread.archived · Semis · at 2026-11-08');
    expect(ids(row.actions)).toEqual(['open', 'new-tab', 'copy-link', 'rename', 'unarchive']);
    run(row.actions.at(-1)!);
    expect(v.unarchiveThread).toHaveBeenCalledWith(expect.objectContaining({ threadId: 'a' }));
  });

  it('opens a thread found by its title where it was left, and at its match by the next action', () => {
    const v = verbs();
    const found = foundOf(turnHit({ thread_id: 'a' }), ['margin']);
    const row = threadRow(threadOfHit(threadHit(), v), v, found);
    run(row.actions[0]);
    expect(v.openThread).toHaveBeenCalledWith('a', 'ws');
    expect(row.actions[1].id).toBe('open-found');
    run(row.actions[1]);
    expect(v.openFound).toHaveBeenCalledWith(found, 'ws');
  });

  it('copies a link to the match, not only to its thread', () => {
    const v = verbs({ openInNewTab: vi.fn() });
    const row = turnRow(turnHit(), ['gross', 'margin'], v);
    run(row.actions.find((action) => action.id === 'new-tab')!);
    expect(v.openInNewTab).toHaveBeenCalledWith('/chat/t/t1?find=gross+margin&turn=4&in=agent');
  });
});

describe('sharedLinkRow', () => {
  const link = { code: 'TnVftlXfU0nN', label: 'app.example.com/a/TnVftlXfU0nN', route: '/shared/TnVftlXfU0nN?path=/#costs', within: { search: '?path=/', hash: '#costs' } };
  const opens = (extra: Partial<LinkOpens> = {}): LinkOpens => ({
    kind: 'file', name: 'q3.md', audience: 'public', audience_name: null, shared_by: null, place: null, ...extra,
  });
  const read = (answer: LinkOpens | undefined, extra: Partial<LinkRead> = {}): LinkRead => ({ opens: answer, hasDrive: true, pending: false, ...extra });
  const enter = (known: LinkRead, v: Verbs) => run(sharedLinkRow(link, known, v).actions[0]);

  it('opens a view-only file beside the files shared with the person, and saves a copy of it', () => {
    const v = verbs();
    const row = sharedLinkRow(link, read(opens()), v);
    expect(ids(row.actions)).toEqual(['open', 'save-copy', 'new-tab']);
    run(row.actions[0]);
    expect(v.openPlace).toHaveBeenCalledWith({ kind: 'shared', code: link.code }, link.within);
    run(row.actions[1]);
    expect(v.saveShared).toHaveBeenCalledWith({ code: link.code, name: 'q3.md' });
  });

  it.each<NonNullable<LinkOpens['place']>>([
    { kind: 'drive', space: 'team-semis', path: 'a/q3.md', name: 'Semis' },
    { kind: 'workspace', workspace_id: 'ws2', path: 'q3.md', name: 'Earnings' },
    { kind: 'thread', thread_id: 't1' },
  ])('opens what the person reaches where it lives, with no copy offered: $kind', (place) => {
    const v = verbs();
    const known = read(opens({ place }));
    expect(ids(sharedLinkRow(link, known, v).actions)).toEqual(['open', 'new-tab']);
    enter(known, v);
    expect(v.openPlace).toHaveBeenCalledWith(place, link.within);
    expect(v.go).not.toHaveBeenCalled();
  });

  it.each([
    ['a chat', opens({ kind: 'thread' })],
    ['an app', opens({ kind: 'app' })],
    ['a link whose read failed', undefined],
  ])('opens %s on its page in the app, keeping the page and section named, with no copy offered', (_what, answer) => {
    const v = verbs();
    expect(ids(sharedLinkRow(link, read(answer), v).actions)).toEqual(['open', 'new-tab']);
    enter(read(answer), v);
    expect(v.go).toHaveBeenCalledWith(link.route);
    expect(v.openPlace).not.toHaveBeenCalled();
  });

  it('opens a view-only file on its page for someone with no Drive, who may still save a copy', () => {
    const v = verbs();
    const row = sharedLinkRow(link, read(opens(), { hasDrive: false }), v);
    run(row.actions[0]);
    expect(v.go).toHaveBeenCalledWith(link.route);
    expect(ids(row.actions)).toContain('save-copy');
  });

  it('waits to open while the link is being read, and for nothing in a new tab', () => {
    const [open, newTab] = sharedLinkRow(link, read(undefined, { pending: true }), verbs()).actions;
    expect(open).toMatchObject({ id: 'open', pending: true });
    expect(newTab).not.toHaveProperty('pending');
  });
});
