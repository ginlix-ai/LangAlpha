import { renderHook, act } from '@testing-library/react';
import { expect, it, vi } from 'vitest';

let select: (text: string, range: Range, backward: boolean) => void;
vi.mock('../../selectionQuote/useTextSelectionCapture', () => ({
  useTextSelectionCapture: ({ onSelect }: { onSelect: typeof select }) => { select = onSelect; },
}));

import { useSelectionContext } from '../useSelectionContext';

it('quotes the lines a selection reached, not the one it stops at the start of', () => {
  const pre = document.createElement('pre');
  // Two blocks of two lines that all read the same, so their words cannot tell them apart.
  pre.innerHTML = [[1, 2], [3, 4]].map((block) => `<span>${block.map((n) => `<span data-line="${n}">same words here\n</span>`).join('')}</span>`).join('');
  document.body.appendChild(pre);
  const { result } = renderHook(() => useSelectionContext({ selectedFile: 'a.txt', fileContent: 'same words here\n'.repeat(4), onAddContext: vi.fn() }));

  const range = document.createRange();
  range.setStart(pre.querySelector('[data-line="2"]')!, 0);
  range.setEnd(pre.lastElementChild!, 0);
  act(() => select('same words here', range, false));
  expect(result.current.selectionTooltip).toMatchObject({ lineStart: 2, lineEnd: 2 });

  // As a triple click leaves it: past the line's newline, at the start of the next.
  range.setStart(pre.lastElementChild!, 0);
  range.setEnd(pre.querySelector('[data-line="4"]')!, 0);
  act(() => select('same words here', range, false));
  expect(result.current.selectionTooltip).toMatchObject({ lineStart: 3, lineEnd: 3 });
});
