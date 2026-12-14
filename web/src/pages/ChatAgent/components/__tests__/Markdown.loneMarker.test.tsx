/**
 * A line that is only a number and a dot is a short answer, not a list: read
 * as one it opens an empty item whose number draws outside the text.
 */
import { describe, it, expect, vi } from 'vitest';
import React from 'react';
import { renderToStaticMarkup } from 'react-dom/server';

vi.mock('@/contexts/ThemeContext', () => ({
  useTheme: () => ({ theme: 'dark', setTheme: () => {} }),
}));

import Markdown from '../Markdown';

function render(content: string, streaming = false): HTMLElement {
  const host = document.createElement('div');
  host.innerHTML = renderToStaticMarkup(<Markdown variant="chat" content={content} streaming={streaming} />);
  return host;
}

describe('Markdown lone ordered-list marker', () => {
  it('draws a post that is only a number and a dot as that text', () => {
    const cases: Array<[string, string]> = [
      ['123.', '123.'],
      ['42.', '42.'],
      ['7)', '7)'],
      ['The sum is\n\n123.', 'The sum is 123.'],
      ['123.\n\nThat is all.', '123. That is all.'],
    ];
    for (const [post, text] of cases) {
      const host = render(post);
      expect(host.querySelector('ol')).toBeNull();
      expect(host.textContent?.replace(/\s+/g, ' ').trim()).toBe(text);
    }
  });

  it('keeps real lists, their empty items, and markers with indented text below', () => {
    const list = render('1. one\n2. two');
    expect([...list.querySelectorAll('li')].map((li) => li.textContent)).toEqual(['one', 'two']);

    // An empty item inside an open list stays one, so its text streaming in
    // a moment later does not reflow the item above.
    expect(render('1. one\n2.').querySelectorAll('li')).toHaveLength(2);
    expect(render('1. one\n\n2.').querySelectorAll('li')).toHaveLength(2);

    expect(render('1.\n   item below').querySelector('li')?.textContent).toBe('item below');
  });

  it('leaves code alone', () => {
    const fenced = render('```\n123.\n```');
    expect(fenced.querySelector('pre')?.textContent).toContain('123.');
    expect(fenced.textContent).not.toContain('\\');
    const inline = render('`a\n123.` b');
    expect(inline.querySelector('code')?.textContent).toBe('a 123.');
  });

  it('holds a lone marker at the streaming tail, then draws the list', () => {
    expect(render('Steps:\n\n1.', true).textContent).not.toContain('1.');
    expect(render('Steps:\n\n1. A', true).querySelector('li')?.textContent).toBe('A');
  });
});
