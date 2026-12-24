/**
 * Raw HTML in a reply or a file is not trusted: it keeps its structure
 * and links, never a style or class that lays it over the app, and a formula
 * cannot set a size that does the same.
 */
import { describe, it, expect, vi } from 'vitest';
import React from 'react';
import { renderToStaticMarkup } from 'react-dom/server';

vi.mock('@/contexts/ThemeContext', () => ({
  useTheme: () => ({ theme: 'dark', setTheme: () => {} }),
}));

import Markdown from '../Markdown';
import { markDraftTokens } from '../messageList/sentMessage';
import { DraftTokenContext } from '../markdown/draftTokenContext';

function render(content: string, element = <Markdown variant="chat" content={content} />): HTMLElement {
  const host = document.createElement('div');
  host.innerHTML = renderToStaticMarkup(element);
  return host;
}

/** Elements outside KaTeX's own output carrying a style or class the author wrote. */
function authoredStyling(host: HTMLElement): Element[] {
  return [...host.querySelectorAll('[style], [class]')].filter(
    (el) => !el.closest('.katex') && /fixed|inset|z-|url\(|position/.test(`${el.getAttribute('style') ?? ''} ${el.getAttribute('class') ?? ''}`),
  );
}

describe('Markdown raw HTML', () => {
  it('drops the styles and classes that would cover the page', () => {
    const host = render(
      '<div class="fixed inset-0 z-50" style="position:fixed;inset:0;z-index:2147483647;background:url(https://x.example/b)">'
      + '<a href="https://x.example/login">Session expired, sign in</a></div>\n\n'
      + 'Text <span style="position:fixed;top:0" class="fixed">over</span> it.\n\n'
      + '<svg width="9999" height="9999" style="position:fixed;top:0;left:0"></svg>\n',
    );

    expect(authoredStyling(host)).toEqual([]);
    expect(host.querySelector('svg[style]')).toBeNull();
    // The text and the link stay, as plain content in the flow.
    expect(host.textContent).toContain('Session expired, sign in');
    expect(host.querySelector('a')?.getAttribute('href')).toBe('https://x.example/login');
  });

  it('keeps the tint a sent message marks its /skill and @file tokens with, and no class a span names', () => {
    const host = render(`${markDraftTokens('/dcf compare with @report.pdf')} <span class="fixed draft-token">x</span>`);

    expect([...host.querySelectorAll('span.draft-token')].map((el) => el.textContent)).toEqual(['/dcf', '@report.pdf']);
    expect(host.querySelector('.fixed')).toBeNull();
  });

  it('hands a host its marked tokens alone, never a span of the words', () => {
    const content = `${markDraftTokens('@ada look')} <span class="draft-token">@ada</span>`;
    const drawn = render(content, (
      <DraftTokenContext value={(token) => <b>{token}</b>}>
        <Markdown variant="chat" content={content} />
      </DraftTokenContext>
    ));

    expect([...drawn.querySelectorAll('b')].map((el) => el.textContent)).toEqual(['@ada']);
  });

  it('still renders math, with KaTeX\'s own styles, after the sanitizer', () => {
    const host = render('Area is $x^2$ and $\\sqrt{2}$.');

    expect(host.querySelectorAll('.katex')).toHaveLength(2);
    expect(host.querySelector('.katex [style]')).not.toBeNull();
  });

  it('caps a size a formula sets', () => {
    const host = render('$\\rule{3000em}{3000em}$');

    const styles = [...host.querySelectorAll('.katex [style]')].map((el) => el.getAttribute('style') ?? '');
    expect(styles.join(';')).not.toMatch(/3000em/);
  });
});
