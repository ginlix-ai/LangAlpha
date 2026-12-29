// @vitest-environment node
import { describe, expect, it } from 'vitest';
import { heldInDraft, readGivenBack, spellOutMentions } from '../chat-input.quoteTokens';
import { formatThreadLink, rewriteThreadLinks, threadMention } from '../chat-input.threadMentions';
import { formatQuoteBlock } from '../chat-input.wire';

const plan = threadMention({ ref: 'launch-plan-4821', title: 'Launch [v2] plan' });
const LINK = '[Launch \\[v2\\] plan](/chat/t/launch-plan-4821)';
const ID = 'a4b2a5bc-68ff-4957-b9aa-95894524e44f';

describe('thread mentions', () => {
  it('goes out as a link and comes back as its token', () => {
    const sent = spellOutMentions('Read @launch-plan-4821, then reply.', [], [plan]);
    expect(sent).toBe(`Read ${LINK}, then reply.`);
    expect(readGivenBack(sent, [], [])).toEqual({ text: 'Read @launch-plan-4821, then reply.', mentions: [plan] });
  });

  it('names a thread with no handle by its id', () => {
    const mention = threadMention({ ref: ID, title: 'Untitled work' });
    expect(mention.token).toBe('@thread-a4b2a5bc');
    expect(spellOutMentions('@thread-a4b2a5bc', [], [mention])).toBe(`[Untitled work](/chat/t/${ID})`);
  });

  it('lasts only while its whole word is in the draft', () => {
    expect(heldInDraft([plan], 'see @launch-plan-4821的结论')).toEqual([plan]);
    for (const draft of ['see @launch-plan-482', 'see @launch-plan-48213', 'x@launch-plan-4821']) expect(heldInDraft([plan], draft)).toEqual([]);
  });

  it('keeps a long or broken title to one short line', () => {
    expect(threadMention({ ref: 'a-1234', title: 'One\n two' }).title).toBe('One two');
    expect(threadMention({ ref: 'a-1234', title: 'x'.repeat(300) }).title).toHaveLength(80);
    expect(threadMention({ ref: 'a-1234', title: '  ' }).title).toBe('a-1234');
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
    'see LINK, ok', '(LINK)', 'see LINKs', '"LINK"', 'LINKLINK', 'a/LINK', '**LINK**', 'LINK.md', '- LINK\n- LINK', '`code`LINK', 'x LINK `LINK`', '对比LINK，再说',
  ])('sends %j as it was after an edit elsewhere', (written) => {
    const sent = written.replaceAll('LINK', formatThreadLink(plan));
    const { text, mentions } = readGivenBack(sent, [], []);
    expect(spellOutMentions(text, [], mentions.filter((m) => m.kind === 'thread'))).toBe(sent);
  });

  it.each([
    'Compare [Original](/chat/t/plan-1234) and [Renamed](/chat/t/plan-1234)', `See [${'long '.repeat(30)}label](/chat/t/plan-1234)`,
  ])('keeps the words of a link that are not its thread\'s title: %j', (sent) => {
    const { text, mentions } = readGivenBack(sent, [], []);
    expect(spellOutMentions(text, [], mentions.filter((m) => m.kind === 'thread'))).toBe(sent);
  });

  it('stays a mention in brackets', () => {
    expect(heldInDraft([plan], 'as before (@launch-plan-4821)')).toEqual([plan]);
    expect(spellOutMentions('(@launch-plan-4821)', [], [plan])).toBe(`(${LINK})`);
  });

  it("leaves a quote's token alone, whatever link its words hold", () => {
    for (const snippet of ['[X](/chat/t/plan-1234)', 'see [X](/chat/t/plan-1234)']) {
      const quote = formatQuoteBlock({ kind: 'quote', snippet, from: { kind: 'message', speaker: 'Agent' } });
      const { text, mentions } = readGivenBack(quote, [], []);
      expect(mentions).toHaveLength(1);
      expect(spellOutMentions(text, mentions.filter((m) => m.kind === 'quote'), [])).toBe(quote);
    }
  });

  it("takes a word of its own beside a file the draft holds, however it comes back", () => {
    const file = { kind: 'file', path: 'launch-plan-4821' } as const;
    const asked = readGivenBack('Read @launch-plan-4821', [plan], [file]);
    const sent = readGivenBack(`Read ${LINK}`, [], [file]);
    for (const { text, mentions } of [asked, sent]) {
      expect(text).toBe('Read @launch-plan-4821-2');
      expect(spellOutMentions(`@launch-plan-4821 ${text}`, [], mentions.filter((m) => m.kind === 'thread'))).toBe(`@launch-plan-4821 Read ${LINK}`);
    }
  });

  it('keeps two threads with one handle apart, from a pick to a draft they come back to', () => {
    const theirs = threadMention({ ref: ID, title: 'Theirs', handle: 'launch-plan-4821' }, [plan.token]);
    expect(theirs.token).toBe('@launch-plan-4821-2');
    const back = readGivenBack('@launch-plan-4821 again', [{ ...theirs, token: plan.token }], [plan]);
    expect(back).toEqual({ text: '@launch-plan-4821-2 again', mentions: [theirs] });
    expect(spellOutMentions('@launch-plan-4821 @launch-plan-4821-2', [], [plan, theirs])).toBe(`${LINK} [Theirs](/chat/t/${ID})`);
  });

  it("leaves a bot's handle beside a link to a thread of the same one", () => {
    const sent = `Ask @launch-plan-4821 about ${LINK}`;
    const { text, mentions } = readGivenBack(sent, [], []);
    expect(text).toBe('Ask @launch-plan-4821 about @launch-plan-4821-2');
    expect(spellOutMentions(text, [], mentions.filter((m) => m.kind === 'thread'))).toBe(sent);
  });
});
