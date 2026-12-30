/** A search's hit in what a task reported, in the pane that shows one task after another. */
import { afterEach, expect, it, vi } from 'vitest';
import { act, renderHook, waitFor } from '@testing-library/react';
import { MemoryRouter, useLocation, useNavigate } from 'react-router';

const toast = vi.hoisted(() => vi.fn());
vi.mock('@/components/ui/use-toast', () => ({ toast }));

import { useFoundInPane } from '../useFoundInPane';

const reveal = vi.fn((_id: string, _part?: unknown, _spot?: () => Range | null) => true);
const uncoverChat = vi.fn();
afterEach(() => { document.body.replaceChildren(); vi.clearAllMocks(); });

const draw = (html: string) => {
  const root = document.createElement('div');
  root.innerHTML = html;
  document.body.append(root);
  return root;
};
const report = (id: string, text: string) => `<div data-message-id="${id}"><div class="markdown-root"><p>${text}</p></div></div>`;

/** The pane follows the address a render behind, as ChatView's active tab does. */
function mount(root: HTMLElement, entry: string) {
  return renderHook(
    ({ shown }: { shown: string }) => {
      const asked = useLocation().pathname.split('/').pop();
      useFoundInPane({ taskId: asked === shown ? shown : undefined, root, ready: true, reveal, uncoverChat });
      return useNavigate();
    },
    { initialProps: { shown: 'a' }, wrapper: ({ children }) => <MemoryRouter initialEntries={[entry]}>{children}</MemoryRouter> },
  );
}
const landed = () => reveal.mock.calls.map(([id]) => id);

it('lands on the last message that says the words, and again when the same hit is picked again', async () => {
  const root = draw(report('a1', 'the margin') + report('a2', 'the margin held') + report('a3', 'done'));
  const view = mount(root, '/t/a?find=margin');
  await waitFor(() => expect(landed()).toEqual(['a2']));
  act(() => void view.result.current('/t/a?find=margin'));
  await waitFor(() => expect(landed()).toEqual(['a2', 'a2']));
});

it('uncovers the chat for a find it lands on, and not for the task opened without one', () => {
  const root = draw(report('a1', 'the margin'));
  const view = mount(root, '/t/a');
  expect(uncoverChat).not.toHaveBeenCalled();
  act(() => void view.result.current('/t/a?find=margin'));
  expect(uncoverChat).toHaveBeenCalledTimes(1);
});

it('lands in the task it goes to from another, and in the first again on Back', async () => {
  const root = draw(report('a1', 'the margin'));
  const view = mount(root, '/t/a?find=margin');
  await waitFor(() => expect(landed()).toEqual(['a1']));
  act(() => void view.result.current('/t/b?find=wafer'));
  root.innerHTML = report('b1', 'a wafer');
  view.rerender({ shown: 'b' });
  await waitFor(() => expect(landed()).toEqual(['a1', 'b1']));
  act(() => void view.result.current(-1));
  root.innerHTML = report('a1', 'the margin');
  view.rerender({ shown: 'a' });
  await waitFor(() => expect(landed()).toEqual(['a1', 'b1', 'a1']));
});

it('clears the marks of a find when Back leaves it for the task as it was opened', async () => {
  class Marks extends Set<Range> { constructor(...ranges: Range[]) { super(ranges); } }
  vi.stubGlobal('Highlight', Marks);
  vi.stubGlobal('CSS', { escape: (id: string) => id, highlights: new Map() });
  const view = mount(draw(report('a1', 'the margin')), '/t/a');
  act(() => void view.result.current('/t/a?find=margin'));
  await waitFor(() => expect(CSS.highlights.has('search-match')).toBe(true));
  act(() => void view.result.current(-1));
  await waitFor(() => expect(CSS.highlights.has('search-match')).toBe(false));
  view.unmount();
  vi.unstubAllGlobals();
});

it('lands on a workflow\'s result, which stands in no message', async () => {
  const root = draw('<pre data-run-result="" style="overflow-y: auto">{"margin": 1}</pre>');
  // jsdom lays nothing out: the words are 900px down in a box 200px high.
  const pre = root.querySelector('pre')!;
  Object.defineProperty(pre, 'clientHeight', { value: 200 });
  Range.prototype.getBoundingClientRect = () => new DOMRect(0, 900 - pre.scrollTop, 40, 20);
  mount(root, '/t/a?find=margin');
  await waitFor(() => expect(pre.scrollTop).toBe(810));
  expect(document.activeElement).toBe(pre);
  expect(reveal).not.toHaveBeenCalled();
});

it('says so when the report draws the words nowhere', async () => {
  mount(draw(report('a1', 'a wafer')), '/t/a?find=margin');
  await waitFor(() => expect(toast).toHaveBeenCalledWith({ title: 'No matches' }), { timeout: 3000 });
  expect(toast).toHaveBeenCalledTimes(1);
  expect(reveal).not.toHaveBeenCalled();
});
