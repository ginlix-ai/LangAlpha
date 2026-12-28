// @vitest-environment node
import { describe, expect, it } from 'vitest';
import { mentionGroups, type MentionableBot, type MentionThread } from '../chat-input.mentionMenu';

const handleOf = (title: string) => `${title.toLowerCase().replace(/ /g, '-')}-4821`;
const thread = (title: string, day: number, workspaceId = 'ws-1'): MentionThread => ({
  threadId: title, handle: handleOf(title), ref: handleOf(title), title, workspaceId, updatedAt: `2026-12-${String(day).padStart(2, '0')}T00:00:00Z`,
});
const bot = (name: string, lastAt = ''): MentionableBot => ({ botId: name, name, handle: name.toLowerCase(), lastAt });
const shown = (groups: ReturnType<typeof mentionGroups>) => groups.map(({ id, rows }) => [id, rows.map((row) => (row.kind === 'bot' ? row.bot.name : row.kind === 'file' ? row.path : row.thread.title))]);

describe('mentionGroups', () => {
  it("lists the place's threads first, then the newest from elsewhere, then bots", () => {
    const here = [thread('Old here', 1), thread('New here', 5)];
    expect(shown(mentionGroups({
      query: '', here, elsewhere: [...here, thread('Older', 8), thread('Newest', 20)], bots: [bot('Quill'), bot('Sage', '2026-12-20')],
    }))).toEqual([['here', ['New here', 'Old here']], ['recent', ['Newest', 'Older']], ['bots', ['Sage', 'Quill']]]);
  });

  it('gives the newest threads more room where there is no place, and leaves out empty groups', () => {
    const elsewhere = Array.from({ length: 9 }, (_, i) => thread(`T${i}`, i + 1));
    expect(shown(mentionGroups({ query: '', here: null, elsewhere, bots: [] }))).toEqual([['recent', ['T8', 'T7', 'T6', 'T5', 'T4', 'T3']]]);
  });

  it('finds a thread by its title or the words of its handle', () => {
    const elsewhere = [thread('Launch plan', 2), thread('Launch budget', 3)];
    const find = (query: string) => shown(mentionGroups({ query, here: null, elsewhere, bots: [] }));
    expect(find('launch')).toEqual([['recent', ['Launch budget', 'Launch plan']]]);
    expect(find('launch-pl')).toEqual([['recent', ['Launch plan']]]);
    expect(find('nothing')).toEqual([]);
  });

  it("puts bots first only once what is typed starts one's name", () => {
    const input = { here: null, elsewhere: [thread('Sales message', 2)], bots: [bot('Sage')] };
    expect(shown(mentionGroups({ ...input, query: 'sa' })).map(([id]) => id)).toEqual(['bots', 'recent']);
    expect(shown(mentionGroups({ ...input, query: 'age' })).map(([id]) => id)).toEqual(['recent', 'bots']);
  });

  it('puts a whole handle above a newer thread that only mentions it, and above files', () => {
    const notes = thread('Notes on launch-plan-4821', 9);
    const input = { here: [notes], elsewhere: [thread('Launch plan', 1)], bots: [], query: 'launch-plan-4821' };
    expect(shown(mentionGroups(input))).toEqual([['recent', ['Launch plan']], ['here', ['Notes on launch-plan-4821']]]);
    expect(shown(mentionGroups({ ...input, files: ['launch-plan-4821.pdf'] }))).toEqual([['recent', ['Launch plan']], ['files', ['launch-plan-4821.pdf']]]);
  });

  it('lists only files until a handle is typed beside them', () => {
    const input = { here: null, elsewhere: [thread('Launch plan', 1)], bots: [bot('Sage')], files: ['b.md', 'data/x.csv', 'a.md'] };
    expect(shown(mentionGroups({ ...input, query: '' }))).toEqual([['files', ['a.md', 'b.md', 'data/x.csv']]]);
    expect(shown(mentionGroups({ ...input, query: 'plan' }))).toEqual([]);
  });
});
