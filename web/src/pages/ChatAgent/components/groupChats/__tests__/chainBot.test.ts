// @vitest-environment node
/**
 * Which bot a comment goes to with no `@`: the writer's own bot under its
 * message, else back down the chain past the writer's own posts to the
 * writer's own bot, a teammate in between ending it. A message about a place
 * in a file is read as any other, and so are its comments.
 */
import { describe, expect, it } from 'vitest';
import type { ThreadPost } from '@/types/bots';
import { chainBotId, impliedBots } from '../chainBot';

const ME = 'u-me';
let seq = 0;
const member = (userId: string, extra: Partial<ThreadPost> = {}): ThreadPost => ({
  post_id: `p${++seq}`, thread_id: 'g1', text: 'hi', to_bots: [], created_at: '2026-12-16T15:00:00Z',
  author: { kind: 'member', user_id: userId, name: userId },
  ...extra,
});
const bot = (ownerId: string, botId: string, extra: Partial<ThreadPost> = {}): ThreadPost => ({
  post_id: `p${++seq}`, thread_id: 'g1', text: 'answer', to_bots: [], created_at: '2026-12-16T15:00:00Z',
  author: { kind: 'bot', user_id: ownerId, name: ownerId, bot_id: botId, bot_name: botId },
  ...extra,
});
const spot = { root_post_id: 'p0', file: null, file_on: null, label: null, quote: 'words', anchor: null };

describe('chainBotId', () => {
  it('sends a comment under my own bot\'s message to that bot', () => {
    expect(chainBotId(bot(ME, 'kit'), [], ME)).toBe('kit');
    expect(chainBotId(bot(ME, 'kit'), [member('u-bo'), bot('u-bo', 'ada')], ME)).toBe('kit');
  });

  it('sends nothing under another person\'s bot\'s message or a person\'s, with no chain', () => {
    expect(chainBotId(bot('u-bo', 'ada'), [], ME)).toBeNull();
    expect(chainBotId(member('u-bo'), [], ME)).toBeNull();
  });

  it('follows the chain back past my own posts to my bot', () => {
    expect(chainBotId(member('u-bo'), [member(ME), bot(ME, 'kit')], ME)).toBe('kit');
    expect(chainBotId(member('u-bo'), [bot(ME, 'kit'), member(ME), member(ME)], ME)).toBe('kit');
  });

  it('ends at a teammate in between, or at another person\'s bot', () => {
    expect(chainBotId(member('u-bo'), [bot(ME, 'kit'), member('u-bo')], ME)).toBeNull();
    expect(chainBotId(member('u-bo'), [bot(ME, 'kit'), bot('u-bo', 'ada')], ME)).toBeNull();
  });

  it('reads a comment\'s spot like any other comment', () => {
    expect(chainBotId(member('u-bo'), [bot(ME, 'kit'), member(ME, { spot })], ME)).toBe('kit');
    expect(chainBotId(member('u-bo'), [bot(ME, 'kit'), member('u-bo', { spot })], ME)).toBeNull();
    expect(chainBotId(member('u-bo'), [bot(ME, 'kit'), bot(ME, 'max', { spot })], ME)).toBe('max');
  });

  it('sends a comment under my own bot\'s message about a place in a file to that bot', () => {
    expect(chainBotId(bot(ME, 'kit', { spot: { ...spot, root_post_id: 'p9', anchor: null } }), [], ME)).toBe('kit');
    expect(chainBotId(member(ME, { spot }), [], ME)).toBeNull();
  });
});

describe('impliedBots', () => {
  it('marks the comments that went where the rule sent them, and no other', () => {
    const message = member('u-bo');
    const answer = bot(ME, 'kit');
    const followUp = member(ME, { to_bots: [{ bot_id: 'kit', name: 'Kit', handle: 'kit' }] });
    const called = member(ME, { to_bots: [{ bot_id: 'max', name: 'Max', handle: 'max' }] });
    const first = member(ME, { to_bots: [{ bot_id: 'kit', name: 'Kit', handle: 'kit' }] });
    const implied = impliedBots(message, [first, answer, followUp, called]);
    expect([...implied.entries()]).toEqual([[followUp.post_id, 'kit']]);
  });

  it('marks every comment under my own bot\'s message that went to it', () => {
    const message = bot(ME, 'kit');
    const comment = member(ME, { to_bots: [{ bot_id: 'kit', name: 'Kit', handle: 'kit' }] });
    expect(impliedBots(message, [comment]).get(comment.post_id)).toBe('kit');
  });

  it('marks no comment that called more bots than the one the rule gives', () => {
    const message = bot(ME, 'kit');
    const comment = member(ME, { to_bots: [{ bot_id: 'kit', name: 'Kit', handle: 'kit' }, { bot_id: 'max', name: 'Max', handle: 'max' }] });
    expect(impliedBots(message, [comment]).size).toBe(0);
  });
});

describe('impliedBots under a message about a place in a file', () => {
  it('marks a comment that went to the message\'s own bot, as under any message', () => {
    const message = bot(ME, 'kit', { spot });
    const reply = member(ME, { to_bots: [{ bot_id: 'kit', name: 'Kit', handle: 'kit' }], spot });
    expect(impliedBots(message, [reply]).get(reply.post_id)).toBe('kit');
  });

  it('marks a comment that follows my bot\'s answer, and none that called another bot', () => {
    const message = member(ME, { spot, to_bots: [{ bot_id: 'kit', name: 'Kit', handle: 'kit' }] });
    const answer = bot(ME, 'kit');
    const followUp = member(ME, { to_bots: [{ bot_id: 'kit', name: 'Kit', handle: 'kit' }] });
    const other = member(ME, { to_bots: [{ bot_id: 'max', name: 'Max', handle: 'max' }] });
    expect([...impliedBots(message, [answer, followUp, other]).entries()]).toEqual([[followUp.post_id, 'kit']]);
  });
});
