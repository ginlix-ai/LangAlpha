import { afterEach, describe, expect, it, vi } from 'vitest';
import { markWords, saidAt, sideAt, uncover, wordRanges } from '../searchMarks';

const bubble = (html: string) => {
  const el = document.createElement('div');
  el.innerHTML = html;
  document.body.append(el);
  return el;
};
const found = (html: string, query: string) => wordRanges([bubble(html)], query).map(String);

afterEach(() => {
  document.body.replaceChildren();
  vi.unstubAllGlobals();
});

describe('wordRanges', () => {
  it('finds words in the message, across elements, and not in what the bubble says around it', () => {
    const html = '<button>DeepSeek model</button><div class="markdown-root"><p>Gross <b>mar</b>gin held.</p><pre><code>margin = 1</code></pre></div>';
    expect(found(html, 'margin')).toEqual(['margin', 'margin']);
    expect(found(html, 'deepseek')).toEqual([]);
  });

  it('never joins a word over two blocks', () => {
    expect(found('<div class="markdown-root"><p>free</p><p>dom</p></div>', 'freedom')).toEqual([]);
  });

  it('finds the words together where they are said so, even in another bubble, else each of them', () => {
    const both = [bubble('<div class="markdown-root"><p>gross sales, then margin</p></div>'), bubble('<div class="markdown-root"><p>its <b>gross</b> margin</p></div>')];
    expect(wordRanges(both, 'gross margin').map(String)).toEqual(['gross margin']);
    expect(wordRanges(both.slice(0, 1), 'gross margin').map(String)).toEqual(['gross', 'margin']);
    // The message a hit names keeps the words it was found by.
    expect(wordRanges(both, 'gross margin', both.slice(0, 1)).map(String)).toEqual(['gross', 'margin', 'gross margin']);
    // Two blocks are not one phrase.
    expect(found('<div class="markdown-root"><p>gross</p><p>margin</p></div>', 'gross margin')).toEqual(['gross', 'margin']);
  });

  it('reads a line break as one, and a bubble drawn inside another once', () => {
    expect(found('<div class="markdown-root"><table><tr><td>topic<br>AI</td></tr></table></div>', 'ai')).toEqual(['AI']);
    const run = bubble('<div class="markdown-root"><p>margin</p></div><div id="b"><div class="markdown-root"><p>margin</p></div></div>');
    expect(wordRanges([run, run.querySelector('#b')!, run], 'margin')).toHaveLength(2);
  });

  it('reads a person\'s bubble that holds no Markdown (file comments)', () => {
    expect(found('<div class="pf-bubble"><span>Is services in the mix?</span></div>', 'services')).toEqual(['services']);
  });
});

describe('markWords', () => {
  const root = bubble;

  it('lands on words in sight before those in a closed details, which uncover opens', () => {
    const el = root('<div class="markdown-root"><details><summary>More</summary><p>margin one</p></details><p>margin two</p></div>');
    const marks = markWords(el, () => [el], 'margin')!;
    expect(marks.at()?.startContainer.textContent).toBe('margin two');
    marks.clear();

    const hidden = markWords(el, () => [el], 'one')!;
    expect(el.querySelector('details')!.open).toBe(false);
    uncover(hidden.at()!);
    expect(el.querySelector('details')!.open).toBe(true);
    hidden.clear();
  });

  it('opens what hides the summary the words are in, and not what it sums up', () => {
    const el = root('<div class="markdown-root"><details id="out"><summary>More</summary><details id="in"><summary>margin</summary><p>x</p></details></details></div>');
    const marks = markWords(el, () => [el], 'margin')!;
    uncover(marks.at()!);
    expect([...el.querySelectorAll('details')].filter((one) => one.open).map((one) => one.id)).toEqual(['out']);
    marks.clear();
  });

  it('stands on the same match when more are drawn around it', async () => {
    const el = root('<div class="markdown-root"><p>margin two</p></div>');
    const marks = markWords(el, () => [el], 'margin', { kept: true })!;
    el.querySelector('.markdown-root')!.insertAdjacentHTML('afterbegin', '<p>margin one</p>');
    await new Promise((done) => requestAnimationFrame(() => requestAnimationFrame(done)));
    expect(marks.at()?.startContainer.textContent).toBe('margin two');
    expect(marks.step(-1)).toBe(true);
    expect(marks.at()?.startContainer.textContent).toBe('margin one');
    marks.clear();
  });

  it('marks nothing, and leaves nothing watching, where nobody says the words', () => {
    const el = root('<div class="markdown-root"><p>margin</p></div>');
    expect(markWords(el, () => [el], 'zebra')).toBeNull();
    // Said, but not where the match must be.
    expect(markWords(el, () => [el], 'margin', { lead: () => [] })).toBeNull();
  });

  it('says whose words a match is in, and the paragraph around it', () => {
    const el = root(`<div class="pf-bubble">the margin?</div><div class="markdown-root"><p>${'so it goes, '.repeat(12)}the <b>margin</b> held.</p><p>Next.</p></div>`);
    const marks = markWords(el, () => [el], 'margin')!;
    expect([sideAt(marks.at()!), saidAt(marks.at()!)]).toEqual(['user', 'the margin?']);
    marks.step(1);
    expect(sideAt(marks.at()!)).toBe('agent');
    expect(saidAt(marks.at()!)).toMatch(/^….*so it goes, the margin held\.$/);
    marks.clear();
  });

  it('draws nothing again once cleared, though a jump still asks where the words are', () => {
    const drawn = new Map<string, unknown>();
    vi.stubGlobal('CSS', { highlights: drawn });
    vi.stubGlobal('Highlight', class { priority = 0; });
    const el = root('<div class="markdown-root"><p>margin</p></div>');
    const marks = markWords(el, () => [el], 'margin')!;
    expect(drawn.size).toBe(2);
    el.click();
    expect(drawn.size).toBe(0);
    el.innerHTML = '<div class="markdown-root"><p>its margin</p></div>';
    expect(String(marks.at())).toBe('margin');
    expect(drawn.size).toBe(0);
  });

  it('finds the words again once their nodes are drawn anew', () => {
    const el = root('<div class="markdown-root"><p>margin</p></div>');
    const marks = markWords(el, () => [el], 'margin')!;
    el.innerHTML = '<div class="markdown-root"><p>late chart</p><p>margin</p></div>';
    expect(marks.at()?.startContainer.isConnected).toBe(true);
    expect(String(marks.at())).toBe('margin');
    marks.clear();
  });
});
