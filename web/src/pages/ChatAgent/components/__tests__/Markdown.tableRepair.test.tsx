/** The repair of a reply's malformed tables reads an escaped pipe as the text it is. */
import { describe, expect, it, vi } from 'vitest';
import { renderToStaticMarkup } from 'react-dom/server';
import Markdown from '../Markdown';

vi.mock('@/contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'dark', setTheme: () => {} }) }));

function rows(lines: string[]): string[][] {
  const host = document.createElement('div');
  host.innerHTML = renderToStaticMarkup(<Markdown variant="chat" content={lines.join('\n')} />);
  return [...host.querySelectorAll('tr')].map((tr) => [...tr.children].map((cell) => cell.textContent?.trim() ?? ''));
}

describe('Markdown tables with escaped pipes', () => {
  it.each<[string, string[], string[][]]>([
    ['in a body cell', ['| a | b |', '|---|---|', '| x \\| y | z |'], [['a', 'b'], ['x | y', 'z']]],
    ['in a header cell', ['| a \\| b | c |', '|---|---|', '| 1 | 2 |'], [['a | b', 'c'], ['1', '2']]],
    ['ending a row with no closing pipe', ['| a | b |', '|---|---|', '| x | y \\|'], [['a', 'b'], ['x', 'y |']]],
    ['beside a row that needs cells', ['| a | b | c |', '|---|---|', '| x \\| y | z |'], [['a', 'b', 'c'], ['x | y', 'z', '']]],
    ['but not after an escaped backslash', ['| a | b |', '|---|---|', '| x \\\\| y |'], [['a', 'b'], ['x \\', 'y']]],
  ])('keeps every cell with one %s', (_where, table, expected) => {
    expect(rows(table)).toEqual(expected);
  });
});
