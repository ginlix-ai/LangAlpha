import { describe, expect, it } from 'vitest';
import { mergeLatest } from '../mergeLatest';

const WORK = '## Working on\n- Report\n\n## Waiting on\n\n## Watching\n- ECB\n';

describe('mergeLatest', () => {
  it('puts a line the bot added in the section it was added to', () => {
    const latest = WORK.replace('- Report', '- Report\n- Rent model');
    expect(mergeLatest(`${WORK}- CPI\n`, WORK, latest))
      .toBe('## Working on\n- Report\n- Rent model\n\n## Waiting on\n\n## Watching\n- ECB\n- CPI\n');
  });

  it('follows a line the bot moved to another section', () => {
    const latest = '## Working on\n\n## Waiting on\n- Report\n\n## Watching\n- ECB\n';
    expect(mergeLatest(`${WORK}- CPI\n`, WORK, latest)).toBe(`${latest}- CPI\n`);
  });

  it('brings a section the draft lacks, with its heading', () => {
    expect(mergeLatest('## Watching\n- ECB\n- CPI', WORK, WORK.replace('## Waiting on', '## Waiting on\n- Marta')))
      .toBe('## Waiting on\n- Marta\n## Watching\n- ECB\n- CPI');
  });

  it('keeps a heading the bot dropped over a line the person added there', () => {
    expect(mergeLatest('## Working on\n- Report\n## Watching\n- CPI', '## Working on\n- Report\n## Watching\n- ECB', '## Working on\n- Report'))
      .toBe('## Working on\n- Report\n## Watching\n- CPI');
  });

  it("keeps a changed header field in the header", () => {
    const read = '---\nname: Timing\ndescription: when\n---\nSend at 8.';
    expect(mergeLatest(`${read}\nMine.`, read, read.replace('when', 'mornings')))
      .toBe('---\nname: Timing\ndescription: mornings\n---\nSend at 8.\nMine.');
  });

  it('puts an opening line the bot added after the header, not before it', () => {
    const read = '---\nname: Timing\n---\n## Rules\n- A';
    expect(mergeLatest(`${read}\n- B`, read, read.replace('## Rules', 'New intro\n## Rules')))
      .toBe('---\nname: Timing\n---\nNew intro\n## Rules\n- A\n- B');
  });

  it('keeps a line the bot added under its item, not under the one the person added', () => {
    const read = '- Alpha\n- Beta';
    expect(mergeLatest(`${read}\n- Mine`, read, '- Alpha\n  - Caller: Ana\n- Beta'))
      .toBe('- Alpha\n  - Caller: Ana\n- Beta\n- Mine');
  });

  it('tells two headings of one name apart', () => {
    const read = '## A\n### Status\n- open\n## B\n### Status\n- open';
    expect(mergeLatest(`${read}\n- Mine`, read, read.replace('- open', '- open\n- Approved A')))
      .toBe('## A\n### Status\n- open\n- Approved A\n## B\n### Status\n- open\n- Mine');
  });

  it('adds and drops one of two lines alike', () => {
    const read = '```\none\n```';
    const two = `${read}\n\n\`\`\`\ntwo\n\`\`\``;
    expect(mergeLatest(`Mine\n${read}`, read, two)).toBe(`Mine\n${two}`);
    expect(mergeLatest(`Mine\n${two}`, two, read)).toBe(`Mine\n${read}`);
  });

  it('holds a line both added once, and one both changed twice', () => {
    expect(mergeLatest('- a\n- new', '- a', '- a\n- new')).toBe('- a\n- new');
    expect(mergeLatest('- mine', '- a', '- theirs')).toBe('- mine\n- theirs');
  });

  it('takes a file with Windows line breaks as the field shows it', () => {
    expect(mergeLatest('- a\n- b\n- mine', '- a\r\n- b', '- a\r\n- new\r\n- b')).toBe('- a\n- new\n- b\n- mine');
  });

  it('merges the largest file a memory may be at once', () => {
    const lines = Array.from({ length: 50_000 }, (_, i) => String(i % 1000));
    const read = lines.join('\n');
    const latest = ['new', ...lines].join('\n');
    const started = performance.now();
    expect(mergeLatest(`${read}\nmine`, read, latest)).toBe(`${latest}\nmine`);
    // Changed all over, it keeps every word of the person's.
    const mine = lines.map((l) => `m${l}`).join('\n');
    expect(mergeLatest(mine, read, latest)).toContain(mine);
    expect(performance.now() - started).toBeLessThan(2000);
  });

  it('leaves the draft as typed when the bot added nothing', () => {
    expect(mergeLatest('- a\n- mine\n\n', '- a\n- b', '- a')).toBe('- a\n- mine\n\n');
  });
});
