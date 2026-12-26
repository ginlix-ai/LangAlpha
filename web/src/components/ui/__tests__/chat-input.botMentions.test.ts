// @vitest-environment node
import { describe, expect, it } from 'vitest';
import { botsInDraft, botToken, CALLS_MAX, mentionBotMenu, menuRows, postText, toldApart, type MentionBot } from '../chat-input.botMentions';

const mentionBotRows = (bots: MentionBot[], q: string, called: MentionBot[] = []) => menuRows(mentionBotMenu(bots, q, called));

const ada: MentionBot = { bot_id: 'b-ada', name: 'Ada', handle: 'ada', ownerName: 'Alan', mine: true, yours: true };
const axe: MentionBot = { bot_id: 'b-axe', name: 'Axe', handle: 'axe', ownerName: 'Alan', mine: true, yours: true };
const bo: MentionBot = { bot_id: 'b-bo', name: 'Bo', handle: 'bo', ownerName: 'Beth', mine: false };

describe('mentionBotRows', () => {
  it("offers the person's own bots and shows another's as blocked, own first", () => {
    const rows = mentionBotRows([bo, ada], '');
    expect(rows.map((r) => [r.bot.handle, r.blocked])).toEqual([['ada', null], ['bo', 'others']]);
  });

  it('matches on handle or name', () => {
    expect(mentionBotRows([ada, bo, axe], 'a').map((r) => r.bot.handle)).toEqual(['ada', 'axe']);
    expect(mentionBotRows([ada, bo], 'B').map((r) => r.bot.handle)).toEqual(['bo']);
  });

  it('offers more of the own bots while the message calls fewer than it takes', () => {
    const rows = mentionBotRows([ada, axe, bo], '', [ada]);
    expect(rows.map((r) => [r.bot.handle, r.blocked])).toEqual([['ada', null], ['axe', null], ['bo', 'others']]);
  });

  it('blocks another own bot once the message calls as many as it takes, but not the ones it calls', () => {
    const own = ['Cy', 'Dee', 'Eli', 'Fay', 'Gus', 'Hal'].map((name): MentionBot => ({ bot_id: `b-${name}`, name, handle: name.toLowerCase(), ownerName: 'Alan', mine: true, yours: true }));
    const called = own.slice(0, CALLS_MAX);
    expect(CALLS_MAX).toBe(5);
    const rows = mentionBotRows([...own, bo], '', called);
    expect(rows.map((r) => [r.bot.handle, r.blocked])).toEqual([
      ['cy', null], ['dee', null], ['eli', null], ['fay', null], ['gus', null], ['hal', 'callsFull'],
    ]);
    expect(mentionBotRows([...own, bo], '', called.slice(1)).find((r) => r.bot.handle === 'hal')?.blocked).toBeNull();
  });
});

describe("the person's other bots", () => {
  const other = (name: string): MentionBot => ({ bot_id: `b-${name}`, name, handle: name.toLowerCase(), ownerName: 'Alan', mine: true, yours: true, joins: true });
  const many = ['Ivy', 'Juno', 'Kit', 'Max', 'Otto', 'Pip', 'Rex', 'Sol'].map(other);

  it('come after the bots in this chat, in a group of their own', () => {
    const menu = mentionBotMenu([bo, ada, other('Kit')], '', []);
    expect(menu.here.map((r) => r.bot.handle)).toEqual(['ada', 'bo']);
    expect(menu.others.map((r) => r.bot.handle)).toEqual(['kit']);
    expect(menu.moreOf).toBeNull();
    expect(menuRows(menu).map((r) => r.bot.handle)).toEqual(['ada', 'bo', 'kit']);
  });

  it('show three before anything is typed, and say how many there are to find', () => {
    const menu = mentionBotMenu([ada, bo, ...many], '', []);
    expect(menu.others.map((r) => r.bot.name)).toEqual(['Ivy', 'Juno', 'Kit']);
    // Ada and the eight others: every bot of the person's, not a teammate's.
    expect(menu.moreOf).toBe(9);
  });

  it('are found by name or handle across all of them as the person types', () => {
    expect(mentionBotMenu([ada, ...many], 'o', []).others.map((r) => r.bot.name)).toEqual(['Juno', 'Otto', 'Sol']);
    const p = mentionBotMenu([ada, ...many], 'p', []);
    expect(p.others.map((r) => r.bot.name)).toEqual(['Pip']);
    expect(p.here).toEqual([]);
    expect(p.moreOf).toBeNull();
    // Five at most while typing, with the line still there for the rest.
    const all = mentionBotMenu([ada, ...many], '', []);
    expect(all.others).toHaveLength(3);
    const wide = mentionBotMenu([...many, ...['Ian', 'Ike', 'Iris'].map(other)], 'i', []);
    expect(wide.others).toHaveLength(5);
    expect(wide.moreOf).toBe(11);
  });

  it('can be picked beside a bot the message calls, until it calls as many as it takes', () => {
    expect(mentionBotMenu([ada, other('Kit')], '', [ada]).others.map((r) => r.blocked)).toEqual([null]);
    const full = mentionBotMenu([...many.slice(0, CALLS_MAX), other('Zed')], 'zed', many.slice(0, CALLS_MAX));
    expect(full.others.map((r) => [r.bot.handle, r.blocked])).toEqual([['zed', 'callsFull']]);
  });

  it("keep a teammate's bot of the same name apart from the person's own", () => {
    const theirs: MentionBot = { ...bo, bot_id: 'b-bo-kit', name: 'Kit', handle: 'kit' };
    const menu = mentionBotMenu([theirs, other('Kit')], 'kit', []);
    expect(menu.here.map((r) => [r.bot.bot_id, r.blocked])).toEqual([['b-bo-kit', 'others']]);
    expect(menu.others.map((r) => [r.bot.bot_id, r.blocked])).toEqual([['b-Kit', null]]);
    expect(botsInDraft('@kit hi', [theirs, other('Kit')]).map((b) => b.bot_id)).toEqual(['b-Kit']);
  });
});

describe('botsInDraft', () => {
  it('finds an own bot by its handle as a word of its own', () => {
    expect(botsInDraft('@ada redo the comps', [ada, bo])).toEqual([ada]);
    expect(botsInDraft('please @ada', [ada])).toEqual([ada]);
  });

  it("reads another member's handle, and a handle inside a word, as plain text", () => {
    expect(botsInDraft('@bo redo the comps', [ada, bo])).toEqual([]);
    expect(botsInDraft('mail me at x@ada or @adam', [ada])).toEqual([]);
  });

  it('takes every own bot named, in the order the draft first names them, each once', () => {
    expect(botsInDraft('@axe then @ada', [ada, axe])).toEqual([axe, ada]);
    expect(botsInDraft('@ada and @axe then @ada again', [axe, ada])).toEqual([ada, axe]);
  });

  it('takes no more than a message calls', () => {
    const own = ['Cy', 'Dee', 'Eli', 'Fay', 'Gus', 'Hal'].map((name): MentionBot => ({ bot_id: `b-${name}`, name, handle: name.toLowerCase(), ownerName: 'Alan', mine: true, yours: true }));
    const called = botsInDraft('@cy @dee @eli @fay @gus @hal look', own);
    expect(called.map((b) => b.handle)).toEqual(['cy', 'dee', 'eli', 'fay', 'gus']);
  });
});

describe('postText', () => {
  it("drops the bot's word and the space after it", () => {
    expect(postText('@ada redo the NVDA comps', [ada])).toBe('redo the NVDA comps');
    expect(postText('redo these @ada  now', [ada])).toBe('redo these now');
  });

  it('keeps indentation and other lines as written', () => {
    expect(postText('@ada look:\n    code line\n- item', [ada])).toBe('look:\n    code line\n- item');
  });

  it('is empty when the draft held only the bot', () => {
    expect(postText('@ada ', [ada])).toBe('');
    expect(postText('@ada @axe ', [ada, axe])).toBe('');
  });

  it("drops every called bot's word, wherever it sits", () => {
    const draft = '@ada @axe compare the comps, @axe takes margins';
    expect(postText(draft, botsInDraft(draft, [ada, axe]))).toBe('compare the comps, takes margins');
  });

  it("keeps a handle of a bot it does not call", () => {
    expect(postText('@ada ask @bo too', [ada])).toBe('ask @bo too');
  });
});

describe("a teammate's bot its owner lets others call", () => {
  const cal: MentionBot = { bot_id: 'b-cal', name: 'Cal', handle: 'cal', ownerName: 'Beth', mine: true, yours: false };

  it('is offered after the person\'s own and before those that cannot be called', () => {
    const rows = mentionBotRows([bo, cal, ada], '');
    expect(rows.map((r) => [r.bot.handle, r.blocked])).toEqual([['ada', null], ['cal', null], ['bo', 'others']]);
  });

  it('is called by its handle, and counts no bot of the person\'s', () => {
    expect(botsInDraft('@cal check this', [ada, cal, bo])).toEqual([cal]);
    const joiner: MentionBot = { ...ada, bot_id: 'b-j', name: 'Jo', handle: 'jo', joins: true };
    const many = ['Ivy', 'Juno', 'Kit', 'Max'].map((name): MentionBot => ({ ...joiner, bot_id: `b-${name}`, name, handle: name.toLowerCase() }));
    expect(mentionBotMenu([cal, ...many], '', []).moreOf).toBe(4);
  });

  it("gives way to the person's own bot of the same handle", () => {
    const twin: MentionBot = { ...cal, bot_id: 'b-beth-ada', name: 'Ada', handle: 'ada' };
    expect(botsInDraft('@ada hi', [twin, ada]).map((b) => b.bot_id)).toEqual(['b-ada']);
  });
});

describe('bots that share a handle', () => {
  const mine: MentionBot = { bot_id: '11111111-aaaa', name: 'Sage', handle: 'sage', ownerName: 'Alan', mine: true, yours: true, joins: true };
  const desk = (id: string, name: string): MentionBot => ({
    bot_id: id, name: 'Sage', handle: 'sage', ownerName: null, kind: 'workspace', mine: true, homeWorkspace: { workspace_id: `ws-${id}`, name },
  });
  const words = (bots: readonly MentionBot[]) => toldApart(bots).map(botToken);

  it('each have a word of their own, the person\'s keeping the handle', () => {
    expect(words([desk('2222', 'Chip Research'), mine])).toEqual(['@sage.Chip-Research', '@sage']);
    expect(words([desk('22222222-b', 'Desk'), desk('33333333-c', 'Desk'), desk('44444444-d', 'Desk')])).toEqual(['@sage', '@sage.Desk', '@sage.Desk-44444444']);
  });

  it('leave alone a list where none do, and one the person may not call', () => {
    const bots = [mine, { ...desk('2222', 'Desk'), mine: false }];
    expect(toldApart(bots)).toBe(bots);
  });

  it('are each called by their own word, both in one message too', () => {
    const bots = toldApart([desk('2222', 'Desk'), mine]);
    const ids = (text: string) => botsInDraft(text, bots).map((b) => b.bot_id);
    expect(ids('@sage look')).toEqual(['11111111-aaaa']);
    expect(ids('@sage.Desk look')).toEqual(['2222']);
    const both = '@sage.Desk and @sage look';
    expect(ids(both)).toEqual(['2222', '11111111-aaaa']);
    expect(postText(both, botsInDraft(both, bots))).toBe('and look');
  });
});

describe("a workspace's bot the person may not call", () => {
  const sage: MentionBot = {
    bot_id: 'b-sage', name: 'Sage', handle: 'sage', ownerName: 'Acme', kind: 'workspace', mine: false,
    homeWorkspace: { workspace_id: 'ws-acme', name: 'Acme' }, unavailable: 'kept_inside',
  };

  it("is blocked as unavailable, where a person's bot is blocked as others'", () => {
    const rows = mentionBotRows([bo, sage, ada], '');
    expect(rows.map((r) => [r.bot.handle, r.blocked])).toEqual([['ada', null], ['bo', 'others'], ['sage', 'unavailable']]);
  });

  it('is open once the chat may reach it', () => {
    const rows = mentionBotRows([{ ...sage, mine: true, unavailable: null }], '');
    expect(rows.map((r) => r.blocked)).toEqual([null]);
  });
});
