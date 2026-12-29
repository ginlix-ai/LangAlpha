// @vitest-environment node
import { describe, expect, it } from 'vitest';
import { botMention, heldInDraft, joinDrafts, readGivenBack, spellOutMentions, tokenMentions, withAdded } from '../chat-input.draftTokens';
import { formatThreadLink, rewriteThreadLinks, threadMention } from '../chat-input.threadMentions';
import { formatQuoteBlock } from '../chat-input.wire';
import { words } from './tokenWords';

const plan = threadMention({ ref: 'launch-plan-4821', title: 'Launch [v2] plan' });
const sage = botMention({ handle: 'sage', name: 'Sage' });
const LINK = '[Launch \\[v2\\] plan](/chat/t/launch-plan-4821)';
const BOTS = [{ handle: 'sage', name: 'Sage' }, { handle: 'quill', name: 'Quill Pen' }];

/** What an edit that changes nothing sends. */
const resent = (sent: string) => {
  const { text, mentions } = readGivenBack(sent, [], [], { bots: BOTS });
  return spellOutMentions(text, tokenMentions(mentions));
};

describe('thread mentions', () => {
  it('reads as its title, goes out as a link and comes back as it was', () => {
    const draft = `Read ${plan.token}, then reply.`;
    expect(words(draft)).toBe('Read Launch [v2] plan, then reply.');
    const sent = spellOutMentions(draft, [plan]);
    expect(sent).toBe(`Read ${LINK}, then reply.`);
    expect(readGivenBack(sent, [], [])).toEqual({ text: draft, mentions: [plan] });
  });

  it('lasts while its token is in the draft, whatever is typed against it', () => {
    expect(heldInDraft([plan], `see${plan.token}的结论`)).toEqual([plan]);
    expect(heldInDraft([plan], 'see Launch [v2] plan')).toEqual([]);
  });

  it('keeps a long or broken title to one short line', () => {
    expect(threadMention({ ref: 'a-1234', title: 'One\n two' }).title).toBe('One two');
    expect(threadMention({ ref: 'a-1234', title: 'x'.repeat(300) }).title).toHaveLength(80);
    expect(words(threadMention({ ref: 'a-1234', title: 'x'.repeat(300) }).token)).toBe(`${'x'.repeat(38)}…`);
    expect(threadMention({ ref: 'a-1234', title: '  ' }).title).toBe('a-1234');
  });

  it('wraps between the words of its title, never after its icon', () => {
    const { token } = threadMention({ ref: 'a-1234', title: 'Osprey dinner: name and party size' });
    expect(token).toMatch(/^\u2003\u2060\u2002\u2060Osprey dinner: name and party size\u2009\u2060$/);
  });

  it('leaves code, quoted words and other links as they were sent', () => {
    const quote = formatQuoteBlock({ kind: 'quote', snippet: LINK, from: { kind: 'message', speaker: 'Agent' } });
    const read = readGivenBack(`${quote} and ${LINK}`, [], []);
    expect(read.mentions.map((m) => m.kind)).toEqual(['quote', 'thread']);
    expect(read.mentions[0]).toMatchObject({ snippet: LINK });
    const untouched = `\`${LINK}\` [settings](/settings) [x](/chat/t/__default__)`;
    expect(rewriteThreadLinks(untouched, () => 'no')).toBe(untouched);
    const escaped = '\\[Launch](/chat/t/launch-plan-4821)';
    expect(rewriteThreadLinks(escaped, () => 'no')).toBe(escaped);
    expect(formatThreadLink(plan)).toBe(LINK);
  });

  it.each([
    'see LINK, ok', '(LINK)', 'see LINKs', '"LINK"', 'LINKLINK', 'a/LINK', '**LINK**', 'LINK.md', '- LINK\n- LINK', '`code`LINK', 'x LINK `LINK`', '对比LINK，再说', '![LINK', '!LINK',
    '`x`@sage', '@sage!next', 'LINK@sage', '@sageLINK', '@sage, @quill and LINK', '(@sage)', '`@sage`', 'a@sage.com', '@sage/notes.md', '@sage的想法', '[@sage](https://example.com)',
  ])('sends %j as it was after an edit elsewhere', (written) => {
    const sent = written.replaceAll('LINK', formatThreadLink(plan));
    expect(resent(sent)).toBe(sent);
  });

  it.each([
    'Compare [Original](/chat/t/plan-1234) and [Renamed](/chat/t/plan-1234)', `See [${'long '.repeat(30)}label](/chat/t/plan-1234)`, 'See [ask @sage](/chat/t/plan-1234)',
  ])('keeps the words of a link that are not its thread\'s title: %j', (sent) => {
    expect(resent(sent)).toBe(sent);
  });

  it("reads nothing in a token's words, whatever they look like", () => {
    for (const title of ['<quote source="A">x</quote>', 'one ` tick', '@sage']) {
      const thread = threadMention({ ref: 'odd-1234', title });
      const draft = `${thread.token} asks @sage and \`code\``;
      const back = readGivenBack(draft, [thread], [], { bots: BOTS });
      expect(back.mentions).toEqual([thread, sage]);
      expect(back.text).toBe(`${thread.token} asks ${sage.token} and \`code\``);
    }
  });

  it('keeps one passage quoted twice, each with its own words, as two', () => {
    const quote = { kind: 'quote', snippet: 'Same', from: { kind: 'message', speaker: 'Agent' } } as const;
    const both = `${formatQuoteBlock({ ...quote, reply: 'yes' })} ${formatQuoteBlock({ ...quote, reply: 'no' })}`;
    const [first, second] = tokenMentions(readGivenBack(both, [], []).mentions);
    expect(withAdded([first], [second])).toEqual([first, second]);
    expect(resent(both)).toBe(both);
  });

  it('is a link still, after a mark that would make it an image or escape it', () => {
    expect(spellOutMentions(`wow!${plan.token}`, [plan])).toBe(`wow! ${LINK}`);
    expect(spellOutMentions(`a\\${plan.token}`, [plan])).toBe(`a\\ ${LINK}`);
  });

  it("goes by its handle where its title may not be told", () => {
    expect(spellOutMentions(`Read ${plan.token}now`, [plan], () => false)).toBe('Read @launch-plan-4821 now');
  });

  it("leaves a token alone, whatever link or handle its words hold", () => {
    for (const snippet of ['[X](/chat/t/plan-1234)', 'see [X](/chat/t/plan-1234)', 'ask @sage']) {
      const quote = formatQuoteBlock({ kind: 'quote', snippet, from: { kind: 'message', speaker: 'Agent' } });
      expect(readGivenBack(quote, [], [], { bots: BOTS }).mentions).toHaveLength(1);
      expect(resent(quote)).toBe(quote);
    }
    // The words of a quote's token may hold code, which must not hide where the token stands.
    const coded = `${formatQuoteBlock({ kind: 'quote', snippet: 'Ask @sage about `x`\nsecond line', reply: 'why?', from: { kind: 'message', speaker: 'Agent' } })} now`;
    expect(resent(coded)).toBe(coded);
    const codedTitle = formatThreadLink(threadMention({ ref: 'code-1234', title: 'Run `x` with @sage' }));
    expect(resent(codedTitle)).toBe(codedTitle);
    const asked = formatThreadLink(threadMention({ ref: 'ask-1234', title: 'Ask @sage about it' }));
    expect(readGivenBack(asked, [], [], { bots: BOTS }).mentions.map((m) => m.kind)).toEqual(['thread']);
    expect(resent(asked)).toBe(asked);
  });

  it('tells two threads of one title apart, from a pick to a draft they come back to', () => {
    const theirs = threadMention({ ref: 'launch-plan-7310', title: plan.title }, [plan.token]);
    expect(words(theirs.token)).toBe('Launch [v2] plan 2');
    const back = readGivenBack(`${plan.token} again`, [{ ...theirs, token: plan.token }], [plan]);
    expect(back).toEqual({ text: `${theirs.token} again`, mentions: [theirs] });
    expect(spellOutMentions(`${plan.token} ${theirs.token}`, [plan, theirs])).toBe(`${LINK} ${LINK.replace('4821', '7310')}`);
  });

  it('numbers one that differs from another only out of sight', () => {
    const hidden = threadMention({ ref: 'launch-plan-7310', title: plan.title }, [], [plan.token]);
    expect(hidden.token).not.toBe(plan.token);
    expect(words(hidden.token)).toBe(words(plan.token));
    expect(words(readGivenBack(hidden.token, [hidden], [plan]).text)).toBe('Launch [v2] plan 2');
  });

  it('reads a quote after a token and a lone tilde', () => {
    const quote = formatQuoteBlock({ kind: 'quote', snippet: 'Revenue grew', from: { kind: 'message', speaker: 'Agent' } });
    expect(readGivenBack(`${plan.token} ~ ${quote}`, [plan], []).mentions.map((m) => m.kind)).toEqual(['thread', 'quote']);
  });

  it('tells them apart in two drafts that come back as one', () => {
    const first = { text: `Read ${plan.token}`, mentions: [plan] };
    const other = { text: `Then ${plan.token}`, mentions: [{ ...plan, ref: 'launch-plan-7310' }] };
    const third = { text: `Last ${plan.token}`, mentions: [{ ...plan, ref: 'launch-plan-9999' }] };
    // A later stop joins what an earlier one gave back.
    const { text, mentions } = joinDrafts([joinDrafts([first, 'plain', other]), third]);
    expect(spellOutMentions(text, tokenMentions(mentions)))
      .toBe(`Read ${LINK}\nplain\nThen ${LINK.replace('4821', '7310')}\nLast ${LINK.replace('4821', '9999')}`);
  });
});

describe('bot mentions', () => {
  it('reads as its name, goes out as its handle and comes back as it was', () => {
    const draft = `Ask ${sage.token}, then reply.`;
    expect(words(draft)).toBe('Ask Sage, then reply.');
    expect(spellOutMentions(draft, [sage])).toBe('Ask @sage, then reply.');
    expect(readGivenBack('Ask @sage, then reply.', [], [], { bots: BOTS })).toEqual({ text: draft, mentions: [sage] });
  });

  it('keeps its handle a word of its own, whatever is typed against it', () => {
    const quill = botMention(BOTS[1]);
    expect(spellOutMentions(`ask${sage.token}now`, [sage])).toBe('ask @sage now');
    expect(spellOutMentions(`${sage.token}${quill.token}.`, [sage, quill])).toBe('@sage @quill.');
    expect(spellOutMentions(`问${sage.token}的想法`, [sage])).toBe('问@sage的想法');
  });
});
