// @vitest-environment node
/**
 * A file's spot posts read as comment records: one per message about a
 * place, with its comments after it, numbered in the order the places were
 * opened, a comment waiting for its message, an unplaceable place left out,
 * a call by name said once, each post's files kept but the spot's own.
 */
import { describe, expect, it } from 'vitest';
import type { ThreadPost } from '@/types/bots';
import { spotAuthors, spotChains, spotComments } from '../postSpots';

const anchor = { kind: 'text', quote: 'q', prefix: '', suffix: '' } as never;
const KIT = { bot_id: 'kit', name: 'Kit', handle: 'kit' };
const post = (id: string, minute: number, root: string, extra: Partial<ThreadPost> = {}): ThreadPost => ({
  post_id: id, thread_id: 'g1', text: 'words', to_bots: [], parent_id: id === root ? null : root,
  created_at: `2026-12-16T15:${String(minute).padStart(2, '0')}:00Z`,
  author: { kind: 'member', user_id: 'u1', name: 'Alan' },
  spot: { root_post_id: root, file: null, file_on: null, label: null, quote: 'q', anchor: id === root ? anchor : null },
  ...extra,
});

describe('a file\'s spots', () => {
  it('chains each place\'s message ahead of its comments, oldest opened first', () => {
    const chains = spotChains([post('b2', 9, 'b1'), post('b1', 5, 'b1'), post('a1', 1, 'a1'), post('a2', 7, 'a1'), post('c2', 8, 'c1')]);
    expect(chains.map((c) => c.posts.map((p) => p.post_id))).toEqual([['a1', 'a2'], ['b1', 'b2']]);
  });

  it('leaves out a message whose place has no anchor', () => {
    expect(spotChains([post('a1', 1, 'a1', { spot: { root_post_id: 'a1', file: null, file_on: null, label: null, quote: 'q', anchor: null } })])).toEqual([]);
  });

  it('numbers the records, says a call by name once, and keeps a stand-in\'s row', () => {
    const [first, second] = spotComments([
      post('a1', 1, 'a1', { to_bots: [KIT] }),
      post('b1', 2, 'b1', { to_bots: [KIT], text: '@kit kept by its client' }),
      post('b2', 3, 'b1'),
    ], 'm1/f1', new Map([['b2', { key: 'pending-x' }]]));
    expect([first.number, second.number]).toEqual([1, 2]);
    expect(first.messages[0].body).toBe('@kit words');
    expect(second.messages.map((m) => [m.message_id, m.body])).toEqual([['b1', '@kit kept by its client'], ['pending-x', 'words']]);
    expect(second.path).toBe('m1/f1');
  });

  it('says every bot a post called by name, in its order', () => {
    const MAX = { bot_id: 'max', name: 'Max', handle: 'max' };
    const [only] = spotComments([post('a1', 1, 'a1', { to_bots: [KIT, MAX] })], 'm1/f1');
    expect(only.messages[0].body).toBe('@kit @max words');
  });

  it('draws a post the feed brought ahead of its send\'s answer in its stand-in\'s place', () => {
    const [chain] = spotComments([
      post('a1', 1, 'a1'),
      post('pending-rk', 2, 'a1'),
      post('a2', 2, 'a1', { request_key: 'rk' }),
      post('b2', 3, 'a1', { request_key: 'someone-else' }),
    ], 'm1/f1');
    expect(chain.messages.map((m) => m.message_id)).toEqual(['a1', 'pending-rk', 'b2']);
  });

  it('leaves out a stand-in whose saved post the send already keys', () => {
    const [chain] = spotComments([post('a1', 1, 'a1'), post('pending-x', 2, 'a1'), post('a2', 2, 'a1')], 'm1/f1', new Map([['a2', { key: 'pending-x' }]]));
    expect(chain.messages.map((m) => m.message_id)).toEqual(['a1', 'pending-x']);
  });

  it('keeps each post\'s files, a files-only answer\'s too, leaving out the file the spot is on', () => {
    const onFile = { file_id: 'f-on', name: 'deck.md', mime_type: 'text/markdown', size: 10 };
    const sheet = { file_id: 'f-sheet', name: 'model.xlsx', mime_type: 'application/octet-stream', size: 2048 };
    const pdf = { file_id: 'f-pdf', name: 'notes.pdf', mime_type: 'application/pdf', size: 300 };
    const spotOn = (root: string) => ({ root_post_id: root, file: onFile, file_on: null, label: null, quote: 'q', anchor: root === 'a1' ? anchor : null });
    const bot = { kind: 'bot', user_id: 'u1', name: 'Alan', bot_id: 'kit', bot_name: 'Kit', bot_handle: 'kit' } as const;
    const [chain] = spotComments([
      // A workspace file's spot: its message carries the copy the spot is on.
      post('a1', 1, 'a1', { files: [onFile, sheet], spot: spotOn('a1') }),
      post('a2', 2, 'a1', { author: bot, text: '', files: [pdf], spot: spotOn('a1') }),
      post('a3', 3, 'a1', { spot: spotOn('a1') }),
    ], 'm1/f1');
    expect(chain.messages.map((m) => [m.body, m.files.map((f) => f.file_id)])).toEqual([
      ['words', ['f-sheet']], ['', ['f-pdf']], ['words', []],
    ]);
    expect(chain.messages[1].post.post_id).toBe('a2');
  });

  it('gives the bot rule each post\'s author, a bot\'s answer as its bot', () => {
    const bot = post('a2', 2, 'a1', { author: { kind: 'bot', user_id: 'u1', name: 'Alan', bot_id: 'kit', bot_name: 'Kit', bot_handle: 'kit' } });
    const [chain] = spotComments([post('a1', 1, 'a1'), bot], 'm1/f1');
    expect(spotAuthors(chain).map((p) => p.author)).toEqual([
      { kind: 'member', user_id: 'u1', name: 'Alan' },
      { kind: 'bot', user_id: 'u1', name: null, bot_id: 'kit' },
    ]);
  });
});
