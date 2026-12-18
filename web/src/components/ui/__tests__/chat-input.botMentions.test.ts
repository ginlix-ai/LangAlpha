// @vitest-environment node
import { describe, expect, it } from 'vitest';
import { botInDraft, mentionBotMenu, menuRows, postText, type MentionBot } from '../chat-input.botMentions';

const mentionBotRows = (bots: MentionBot[], q: string, called: MentionBot | null) => menuRows(mentionBotMenu(bots, q, called));

const ada: MentionBot = { bot_id: 'b-ada', name: 'Ada', handle: 'ada', ownerName: 'Alan', mine: true };
const axe: MentionBot = { bot_id: 'b-axe', name: 'Axe', handle: 'axe', ownerName: 'Alan', mine: true };
const bo: MentionBot = { bot_id: 'b-bo', name: 'Bo', handle: 'bo', ownerName: 'Beth', mine: false };

describe('mentionBotRows', () => {
  it("offers the person's own bots and shows another's as blocked, own first", () => {
    const rows = mentionBotRows([bo, ada], '', null);
    expect(rows.map((r) => [r.bot.handle, r.blocked])).toEqual([['ada', null], ['bo', 'others']]);
  });

  it('matches on handle or name', () => {
    expect(mentionBotRows([ada, bo, axe], 'a', null).map((r) => r.bot.handle)).toEqual(['ada', 'axe']);
    expect(mentionBotRows([ada, bo], 'B', null).map((r) => r.bot.handle)).toEqual(['bo']);
  });

  it('blocks a second own bot once the message calls one, but not the one it calls', () => {
    const rows = mentionBotRows([ada, axe, bo], '', ada);
    expect(rows.map((r) => [r.bot.handle, r.blocked])).toEqual([['ada', null], ['axe', 'onePerMessage'], ['bo', 'others']]);
  });
});

describe("the person's other bots", () => {
  const other = (name: string): MentionBot => ({ bot_id: `b-${name}`, name, handle: name.toLowerCase(), ownerName: 'Alan', mine: true, joins: true });
  const many = ['Ivy', 'Juno', 'Kit', 'Max', 'Otto', 'Pip', 'Rex', 'Sol'].map(other);

  it('come after the bots in this chat, in a group of their own', () => {
    const menu = mentionBotMenu([bo, ada, other('Kit')], '', null);
    expect(menu.here.map((r) => r.bot.handle)).toEqual(['ada', 'bo']);
    expect(menu.others.map((r) => r.bot.handle)).toEqual(['kit']);
    expect(menu.moreOf).toBeNull();
    expect(menuRows(menu).map((r) => r.bot.handle)).toEqual(['ada', 'bo', 'kit']);
  });

  it('show three before anything is typed, and say how many there are to find', () => {
    const menu = mentionBotMenu([ada, bo, ...many], '', null);
    expect(menu.others.map((r) => r.bot.name)).toEqual(['Ivy', 'Juno', 'Kit']);
    // Ada and the eight others: every bot of the person's, not a teammate's.
    expect(menu.moreOf).toBe(9);
  });

  it('are found by name or handle across all of them as the person types', () => {
    expect(mentionBotMenu([ada, ...many], 'o', null).others.map((r) => r.bot.name)).toEqual(['Juno', 'Otto', 'Sol']);
    const p = mentionBotMenu([ada, ...many], 'p', null);
    expect(p.others.map((r) => r.bot.name)).toEqual(['Pip']);
    expect(p.here).toEqual([]);
    expect(p.moreOf).toBeNull();
    // Five at most while typing, with the line still there for the rest.
    const all = mentionBotMenu([ada, ...many], '', null);
    expect(all.others).toHaveLength(3);
    const wide = mentionBotMenu([...many, ...['Ian', 'Ike', 'Iris'].map(other)], 'i', null);
    expect(wide.others).toHaveLength(5);
    expect(wide.moreOf).toBe(11);
  });

  it('cannot be picked once the message calls another bot', () => {
    const menu = mentionBotMenu([ada, other('Kit')], '', ada);
    expect(menu.others.map((r) => r.blocked)).toEqual(['onePerMessage']);
  });

  it("keep a teammate's bot of the same name apart from the person's own", () => {
    const theirs: MentionBot = { ...bo, bot_id: 'b-bo-kit', name: 'Kit', handle: 'kit' };
    const menu = mentionBotMenu([theirs, other('Kit')], 'kit', null);
    expect(menu.here.map((r) => [r.bot.bot_id, r.blocked])).toEqual([['b-bo-kit', 'others']]);
    expect(menu.others.map((r) => [r.bot.bot_id, r.blocked])).toEqual([['b-Kit', null]]);
    expect(botInDraft('@kit hi', [theirs, other('Kit')])?.bot_id).toBe('b-Kit');
  });
});

describe('botInDraft', () => {
  it('finds an own bot by its handle as a word of its own', () => {
    expect(botInDraft('@ada redo the comps', [ada, bo])).toBe(ada);
    expect(botInDraft('please @ada', [ada])).toBe(ada);
  });

  it("reads another member's handle, and a handle inside a word, as plain text", () => {
    expect(botInDraft('@bo redo the comps', [ada, bo])).toBeNull();
    expect(botInDraft('mail me at x@ada or @adam', [ada])).toBeNull();
  });

  it('takes the first own bot named when two are', () => {
    expect(botInDraft('@axe then @ada', [ada, axe])).toBe(axe);
  });
});

describe('postText', () => {
  it("drops the bot's word and the space after it", () => {
    expect(postText('@ada redo the NVDA comps', ada)).toBe('redo the NVDA comps');
    expect(postText('redo these @ada  now', ada)).toBe('redo these now');
  });

  it('keeps indentation and other lines as written', () => {
    expect(postText('@ada look:\n    code line\n- item', ada)).toBe('look:\n    code line\n- item');
  });

  it('is empty when the draft held only the bot', () => {
    expect(postText('@ada ', ada)).toBe('');
  });
});
