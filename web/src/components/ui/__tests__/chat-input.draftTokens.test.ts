// @vitest-environment node
import { describe, expect, it } from 'vitest';
import { mentionPillKeys, refreshSideChat, sameMention } from '../chat-input.helpers';
import { keepTokensWhole, quoteToken, readGivenBack, spellOutMentions, tokenAround } from '../chat-input.draftTokens';
import type { QuoteMention } from '../chat-input.types';
import { words } from './tokenWords';

describe('spellOutMentions', () => {
  const quote = (snippet: string, token: string, reply?: string): QuoteMention => ({ kind: 'quote', from: { kind: 'message', speaker: 'Analyst' }, snippet, token, reply });

  it('puts each quote where its token sits among the typed words', () => {
    const draft = 'first\n“One?” yes\nthen “Two?”  ';
    expect(spellOutMentions(draft, [quote('Two?', '“Two?”', 'no'), quote('One?', '“One?”')])).toBe(
      'first\n<quote source="Analyst">One?</quote> yes\nthen <quote source="Analyst">Two?</quote>\n<reply>no</reply>',
    );
  });

  it('takes neither a token nor a dollar pattern from inside a quote', () => {
    const out = spellOutMentions('“A” “B”', [quote('cites “B” for $& and $1', '“A”'), quote('b', '“B”')]);
    expect(out).toBe('<quote source="Analyst">cites “B” for $& and $1</quote> <quote source="Analyst">b</quote>');
  });

  it('leaves a draft with no quotes exactly as typed', () => {
    expect(spellOutMentions(' plain ', [])).toBe(' plain ');
  });
});

describe('quoteToken', () => {
  it('reads as where the quote starts, on one line', () => {
    expect(words(quoteToken('\nWhich ticker\nnext', []))).toBe('Which ticker');
    expect(words(quoteToken('Which ticker should we use for this whole model of ours?', []))).toBe('Which ticker should we use for this wh…');
    expect(words(quoteToken('一二三四五六七八九十一二三四五六七八九十一二三', []))).toBe('一二三四五六七八九十一二三四五六七八九…');
  });

  it('wraps between its words, as the text around it does', () => {
    expect(quoteToken('two words', [])).toContain('two words');
  });

  it('keeps two quotes that start alike apart, and one from being the start of another', () => {
    const first = quoteToken('Same', []);
    const second = quoteToken('Same', [first]);
    expect(words(second)).toBe('Same 2');
    expect(words(quoteToken('Same', [first, second]))).toBe('Same 3');
    expect(quoteToken('Same words', []).includes(first)).toBe(false);
  });
});

describe('tokenAround', () => {
  it('finds a token only with the caret strictly inside it', () => {
    const text = 'a “x” “x”';
    expect(tokenAround(text, 2, ['“x”'])).toBeNull();
    expect(tokenAround(text, 3, ['“x”'])).toEqual({ start: 2, end: 5 });
    expect(tokenAround(text, 5, ['“x”'])).toBeNull();
    expect(tokenAround(text, 7, ['“x”'])).toEqual({ start: 6, end: 9 });
  });
});

describe('spellOutMentions, with a token cut short', () => {
  it('sends none of the marks a broken token left behind', () => {
    const token = quoteToken('Revenue grew', []);
    const broken = `before ${token.slice(0, 7)} after`;
    expect(spellOutMentions(broken, [])).not.toMatch(/[\u2003\u2060\u2002]/);
  });

  it('leaves what is typed alone when there is no quote', () => {
    expect(spellOutMentions('  indented\n', [])).toBe('  indented\n');
  });
});

describe('keepTokensWhole', () => {
  const token = quoteToken('Revenue grew', []);
  const other = quoteToken('Margins fell', []);
  const before = `a ${token} b`;

  it('takes the whole token when an edit cuts into it', () => {
    const at = before.indexOf(token) + 4;
    expect(keepTokensWhole(before, before.slice(0, at) + before.slice(at + 2), [token], at)).toEqual({ text: 'a  b', caret: 2 });
  });

  it('puts what lands inside a token after it', () => {
    const at = before.indexOf(token) + 4;
    expect(keepTokensWhole(before, `${before.slice(0, at)}x${before.slice(at)}`, [token], at + 1)).toEqual({ text: `a ${token}x b`, caret: 2 + token.length + 1 });
  });

  it('has nothing to say about an edit beside it, or one that removes it whole', () => {
    expect(keepTokensWhole(before, `${before}!`, [token], before.length + 1)).toBeNull();
    expect(keepTokensWhole(before, 'a  b', [token], 2)).toBeNull();
  });

  it('leaves the next token alone when one that starts alike goes', () => {
    expect(keepTokensWhole(`${token} ${other}`, other, [token, other], 0)).toBeNull();
  });

  it('leaves the next token alone when another is put before it', () => {
    expect(keepTokensWhole(`${other}foo`, `${token}${other}foo`, [other], token.length)).toBeNull();
  });
});

it('keeps identical quotes from different side chats independently removable', () => {
  const chip = {
    kind: 'chip', source: 'side-chat', parentId: 'parent', sideId: 'a',
    label: 'Aside', snippet: 'identical', bookmark: 'first', throughTurn: 1, after: null,
  } as const;
  const other = { ...chip, sideId: 'b' };
  const later = { ...chip, after: 'first', bookmark: 'second', throughTurn: 2 };
  const combined = { ...later, after: null, snippet: 'both' };
  expect(refreshSideChat([chip, other, later], combined)).toEqual([combined, other]);
  expect(refreshSideChat([chip, other, later], chip)).toEqual([chip, other, later]);
  expect(sameMention(chip, other)).toBe(false);
  const keys = mentionPillKeys([chip, later]);
  expect(keys[0]).not.toBe(keys[1]);
  expect(mentionPillKeys([combined])).toEqual([keys[0]]);
  expect(mentionPillKeys([later])).toEqual([keys[1]]);
  expect(readGivenBack('', [chip, later], [later]).mentions).toEqual([chip]);
  expect(readGivenBack('', [later], [combined]).mentions).toEqual([later]);
  expect(readGivenBack('', [{ ...chip }], [chip]).mentions).toEqual([]);
});

it('keeps the restored boundaries when a refresh ends inside the next side-chat range', () => {
  const first = {
    kind: 'chip', source: 'side-chat', parentId: 'parent', sideId: 'aside',
    label: 'Turn 1', snippet: 'one', after: null, bookmark: 'a', throughTurn: 1,
  } as const;
  const rest = { ...first, label: 'Turns 2–4', snippet: 'two three four', after: 'a', bookmark: 'd', throughTurn: 4 };
  const capped = { ...first, label: 'Turns 1–3', snippet: 'one two three', bookmark: 'c', throughTurn: 3 };
  const other = { ...first, sideId: 'other' };
  const held = [first, other, rest];
  expect(refreshSideChat(held, capped)).toEqual(held);
  expect(refreshSideChat([rest, first], capped)).toEqual([rest, first]);
  expect(refreshSideChat([rest], { ...capped, after: 'a' })).toEqual([rest]);
  const all = { ...first, label: 'Turns 1–4', snippet: 'one two three four', bookmark: 'd', throughTurn: 4 };
  expect(refreshSideChat(held, all)).toEqual([all, other]);
  const reset = { ...capped, reset: true };
  expect(refreshSideChat(held, reset)).toEqual([reset, other]);
});

describe('sameMention on a file quote', () => {
  const from = { kind: 'file', path: 'a.md', label: 'a.md', lineCount: 1 } as const;

  it('takes a range that was never known, however it reads back, as itself', () => {
    expect(sameMention({ kind: 'quote', snippet: 'x', from: { ...from, lineStart: null, lineEnd: null } }, { kind: 'quote', snippet: 'x', from })).toBe(true);
  });

  it('tells the same words on another line apart', () => {
    expect(sameMention({ kind: 'quote', snippet: 'x', from: { ...from, lineStart: 1, lineEnd: 1 } }, { kind: 'quote', snippet: 'x', from: { ...from, lineStart: 9, lineEnd: 9 } })).toBe(false);
  });
});

describe('sameMention on a quote from a message', () => {
  const quote = (message?: string) => ({ kind: 'quote', snippet: 'x', from: { kind: 'message', speaker: 'Analyst', message } }) as const;

  it('tells the same words in two replies apart', () => {
    expect(sameMention(quote('m1'), quote('m2'))).toBe(false);
    expect(sameMention(quote('m1'), quote('m1'))).toBe(true);
  });

  it('takes one read back from what was sent as the one it was', () => {
    expect(sameMention(quote('m1'), quote())).toBe(true);
  });
});

it.each([
  '[site](https://example.com/?q=@sage)', '![chart](https://example.com/中@sage.png)', '[a](https://example.com/x_(y=@sage)_z)', '[a](<https://example.com/a b=@sage>)', 'https://example.com/?q=@sage',
])('leaves a handle inside an address as it is: %s', (text) => {
  const bots = [{ handle: 'sage', name: 'Sage' }];
  expect(readGivenBack(text, [], [], { bots })).toEqual({ text, mentions: [] });
  expect(readGivenBack(`${text} @sage`, [], [], { bots }).mentions).toHaveLength(1);
});
