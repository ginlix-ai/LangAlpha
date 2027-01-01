import { act, render } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { ViewerCommentsTarget } from '../../ViewerComments';

vi.mock('@/contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'light' }) }));
vi.mock('../../ViewerComments', () => ({ ViewerComments: () => <div data-testid="comments" /> }));

import { CodeFile } from '../CodeFile';
import { lineText } from '../codeSpots';

const file = (lines: number, word = 'line') => Array.from({ length: lines }, (_, i) => `${word} ${i + 1}`).join('\n');
const comments = {} as ViewerCommentsTarget;

describe('CodeFile draws a long file in steps', () => {
  beforeEach(() => { vi.useFakeTimers(); });
  afterEach(() => { vi.useRealTimers(); });

  const numbers = (root: HTMLElement) => [...root.querySelectorAll('[data-line]')].map((l) => Number(l.getAttribute('data-line')));
  const inOrder = (n: number) => Array.from({ length: n }, (_, i) => i + 1);
  /** One step: a frame, the timer after it, and the draw they lead to. */
  const step = () => act(async () => { await vi.advanceTimersByTimeAsync(20); });
  const finish = async () => { for (let i = 0; i < 20; i += 1) await step(); };
  /** The highlighter's own code loads first, once. */
  const opened = () => vi.dynamicImportSettled().then(() => act(async () => {}));

  // First in the file: the highlighter loads once, for every test after it.
  it('never shows more lines than the next draw keeps while the highlighter loads', async () => {
    const view = (range: [number, number] | null) => <CodeFile content={file(3000)} language="text" lineRange={range} comments={null} />;
    const { container, rerender } = render(view(null));
    const code = () => container.querySelector('code:last-of-type')!.textContent!;
    expect(code()).toContain('line 250');
    expect(code()).not.toContain('line 251');
    rerender(view([600, 600]));
    rerender(view(null));
    expect(code()).toContain('line 850');
    await opened();
    expect(numbers(container).length).toBeGreaterThanOrEqual(850);
    await finish();
    expect(numbers(container)).toEqual(inOrder(3000));
  });

  it('shows the first lines at once, then every line once and in order', async () => {
    const { container } = render(<CodeFile content={file(3100)} language="text" lineRange={null} comments={null} />);
    await opened();
    expect(numbers(container)).toEqual(inOrder(250));
    await step();
    expect(numbers(container)).toEqual(inOrder(500));
    await finish();
    expect(numbers(container)).toEqual(inOrder(3100));
  });

  // The patched half of react-syntax-highlighter: a token over several lines is cut, and its tail starts the next line.
  it.each([
    ['ends in one', 'a = 1\ns = """one\n\n  two"""\n"""x\ny\n\n'],
    ['has two side by side', '"""a\nb""""""c\nd""" + e\n\n\nf = 1'],
    ['has code after one', 'x = """a\nb""" + str(1)  # c\ny = 2'],
    ['is one', '"""a\n\nb"""'],
  ])('gives each line its own text when a file with tokens over several lines %s', async (_, source) => {
    const { container } = render(<CodeFile content={source} language="python" lineRange={null} comments={null} />);
    await opened();
    await finish();
    const lines = [...container.querySelectorAll('[data-line]')];
    expect(lines.map((l) => lineText(l))).toEqual(source.split('\n'));
    expect(container.querySelector('.token.triple-quoted-string, .token.string')).not.toBeNull();
  });

  it('has the line the file is opened at in the first draw', async () => {
    const { container } = render(<CodeFile content={file(3000)} language="text" lineRange={[1400, 1402]} comments={null} />);
    await opened();
    expect(container.querySelector('[data-line="1402"]')).toHaveClass('file-focus-line');
    expect(numbers(container).length).toBeLessThan(3000);
  });

  it.each([1400, 2990])('keeps the lines a jump to line %i drew once the jump is let go', async (line) => {
    const view = (range: [number, number] | null) => <CodeFile content={file(3000)} language="text" lineRange={range} comments={null} />;
    const { container, rerender } = render(view(null));
    await opened();
    rerender(view([line, line]));
    const drawn = numbers(container).length;
    expect(drawn).toBeGreaterThanOrEqual(line);
    rerender(view(null));
    expect(numbers(container)).toHaveLength(drawn);
  });

  it('places comments only once every line is there to hold one', async () => {
    const { container, queryByTestId } = render(<CodeFile content={file(900)} language="text" lineRange={null} comments={comments} />);
    await opened();
    expect(numbers(container)).toHaveLength(250);
    expect(queryByTestId('comments')).toBeNull();
    await finish();
    expect(numbers(container)).toHaveLength(900);
    expect(queryByTestId('comments')).not.toBeNull();
  });

  it.each([10, 1000])('draws an edit to an open file of %i lines whole, lines it adds included', async (lines) => {
    const { container, rerender } = render(<CodeFile content={file(lines)} language="text" lineRange={null} comments={null} />);
    await opened();
    await finish();
    rerender(<CodeFile content={file(2600, 'edited')} language="text" lineRange={null} comments={null} />);
    expect(numbers(container)).toEqual(inOrder(2600));
    expect(container.querySelector('[data-line="2600"]')).toHaveTextContent('edited 2600');
  });
});
