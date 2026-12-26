// @vitest-environment node
import { describe, expect, it } from 'vitest';
import type { Bot, SeatedBot, ThreadPost } from '@/types/bots';
import {
  authorRef, botWhere, calledRefs, chatBotDirectory, clashingOwners, currentRef, ownerClash, ownNameTwin, shortOwnerName,
  type BotRef,
} from '../chatBots';

const ALAN = { user_id: 'u-alan', name: 'Alan Archer' };
const BO = { user_id: 'u-bo', name: 'Bo Bell' };

const seated = (bot_id: string, name: string, handle: string, owner = ALAN, place: SeatedBot['place'] = 'workspace'): SeatedBot => ({
  bot_id, name, handle, owner, mine: owner === ALAN, added_at: '', place, chat_count: 0,
});
const botPost = (bot_id: string | null, name: string, handle: string, owner = ALAN): ThreadPost => ({
  post_id: `p-${bot_id}-${name}`, thread_id: 't', text: 'hi', created_at: '', to_bots: [],
  author: { kind: 'bot', user_id: owner.user_id, name, bot_id, bot_name: name, bot_handle: handle, owner_name: owner.name },
});
const ref = (botId: string | null, name: string, handle: string, owner = ALAN): BotRef => ({
  botId, name, handle, owner: { userId: owner.user_id, name: owner.name },
});
const own = (bot_id: string, name: string, handle: string) => ({ bot_id, name, handle, thread_id: `c-${bot_id}` }) as Bot;

const dir = (over: Partial<Parameters<typeof chatBotDirectory>[0]> = {}) => chatBotDirectory({
  seated: [], seatedRead: true, posts: [], mine: null, meId: ALAN.user_id, ...over,
});

describe('who a post names', () => {
  it("reads a bot's post as the bot, owned by the post's writer", () => {
    expect(authorRef(botPost('b1', 'Ada', 'ada', BO))).toEqual(ref('b1', 'Ada', 'ada', BO));
  });

  it('reads the called bot with its owner, and the writer as owner where an older server leaves it out', () => {
    const post: ThreadPost = {
      ...botPost(null, '', ''), author: { kind: 'member', user_id: BO.user_id, name: BO.name },
      to_bots: [{ bot_id: 'b2', name: 'Ada', handle: 'ada', owner: { user_id: BO.user_id, name: BO.name } }],
    };
    expect(calledRefs(post)).toEqual([ref('b2', 'Ada', 'ada', BO)]);
    expect(calledRefs({ ...post, to_bots: [{ bot_id: 'b2', name: 'Ada', handle: 'ada' }] })).toEqual([ref('b2', 'Ada', 'ada', BO)]);
  });

  it('reads every bot a post calls, in its order, and each into the chat\'s directory', () => {
    const post: ThreadPost = {
      ...botPost(null, '', ''), author: { kind: 'member', user_id: BO.user_id, name: BO.name },
      to_bots: [{ bot_id: 'b2', name: 'Ada', handle: 'ada' }, { bot_id: 'b3', name: 'Rex', handle: 'rex' }],
    };
    expect(calledRefs(post)).toEqual([ref('b2', 'Ada', 'ada', BO), ref('b3', 'Rex', 'rex', BO)]);
    expect([...dir({ posts: [post] }).known.keys()]).toEqual(['b2', 'b3']);
  });
});

describe("a bot's look", () => {
  const look = { kind: 'photo', url: 'https://example.com/ada.png' };

  it('comes with the bot from the post, the call and the seat, whoever owns it', () => {
    const post = botPost('b1', 'Ada', 'ada', BO);
    expect(authorRef({ ...post, author: { ...post.author, bot_avatar: look } })?.avatar).toEqual(look);
    const called: ThreadPost = {
      ...botPost(null, '', ''), author: { kind: 'member', user_id: BO.user_id, name: BO.name },
      to_bots: [{ bot_id: 'b1', name: 'Ada', handle: 'ada', owner: { user_id: BO.user_id, name: BO.name }, avatar: look }],
    };
    expect(calledRefs(called)[0]?.avatar).toEqual(look);
    const d = dir({ seated: [{ ...seated('b1', 'Ada', 'ada', BO), avatar: look }] });
    expect(currentRef(d, ref('b1', 'Ada', 'ada', BO)).avatar).toEqual(look);
  });
});

describe('where a bot is, seen from the chat', () => {
  it('is in this chat or the whole workspace while the chat lists it', () => {
    const d = dir({ seated: [seated('b1', 'Ada', 'ada', ALAN, 'chats'), seated('b2', 'Kai', 'kai', BO)] });
    expect(botWhere(d, ref('b1', 'Ada', 'ada'))).toBe('chat');
    expect(botWhere(d, ref('b2', 'Kai', 'kai', BO))).toBe('workspace');
  });

  it("is no longer here when the chat's list leaves it out, and unknown while that list loads", () => {
    expect(botWhere(dir(), ref('b2', 'Kai', 'kai', BO))).toBe('gone');
    expect(botWhere(dir({ seatedRead: false }), ref('b2', 'Kai', 'kai', BO))).toBeNull();
  });

  it("is deleted with no id, or when it is the viewer's and no longer among their bots", () => {
    expect(botWhere(dir(), ref(null, 'Ada', 'ada', BO))).toBe('deleted');
    expect(botWhere(dir({ mine: [own('b1', 'Ada', 'ada')] }), ref('b1', 'Ada', 'ada'))).toBe('gone');
    expect(botWhere(dir({ mine: [] }), ref('b1', 'Ada', 'ada'))).toBe('deleted');
  });

  it('gives a renamed bot as it is now', () => {
    const d = dir({ seated: [seated('b1', 'Ada Lovelace', 'ada')] });
    expect(currentRef(d, ref('b1', 'Ada', 'ada')).name).toBe('Ada Lovelace');
    expect(currentRef(dir({ mine: [own('b1', 'Ade', 'ade')] }), ref('b1', 'Ada', 'ada'))).toMatchObject({ name: 'Ade', handle: 'ade' });
  });
});

describe('same names', () => {
  it("clashes with another person's bot of the same name or handle, in any case", () => {
    const d = dir({ seated: [seated('b1', 'Ada', 'ada'), seated('b2', 'ADA', 'lovelace', BO), seated('b3', 'Kai', 'kai', BO)] });
    expect(ownerClash(d, ref('b1', 'Ada', 'ada'))).toBe(true);
    expect(ownerClash(d, ref('b3', 'Kai', 'kai', BO))).toBe(false);
    const handles = dir({ seated: [seated('b1', 'Ada', 'ada'), seated('b2', 'Augusta', 'ada', BO)] });
    expect(ownerClash(handles, ref('b2', 'Augusta', 'ada', BO))).toBe(true);
  });

  it('counts a bot that only posted here, and not two bots of one owner', () => {
    expect(ownerClash(dir({ posts: [botPost('b2', 'Ada', 'ada', BO)] }), ref('b1', 'Ada', 'ada'))).toBe(true);
    const twins = dir({ seated: [seated('b1', 'Ada', 'ada'), seated('b2', 'Ada', 'ada2')] });
    expect(ownerClash(twins, ref('b1', 'Ada', 'ada'))).toBe(false);
    expect(ownNameTwin(twins, ref('b1', 'Ada', 'ada'))).toBe(true);
    expect(ownNameTwin(dir({ seated: [seated('b1', 'Ada', 'ada'), seated('b2', 'Ada', 'ada', BO)] }), ref('b1', 'Ada', 'ada'))).toBe(false);
  });

  it("names an owner by first name, or whole where another clashing owner shares it", () => {
    expect(shortOwnerName('Bo Bell')).toBe('Bo');
    expect(shortOwnerName('Bo Bell', ['Bo Chen'])).toBe('Bo Bell');
    expect(shortOwnerName('Bo Bell', ['Bo Bell', 'Alan Archer'])).toBe('Bo');
    expect(shortOwnerName('  ')).toBeNull();
    const d = dir({ seated: [seated('b1', 'Ada', 'ada', { user_id: 'u-b2', name: 'Bo Chen' }), seated('b2', 'Ada', 'ada', BO)] });
    expect(clashingOwners(d, ref('b2', 'Ada', 'ada', BO))).toEqual(['Bo Chen']);
  });
});
