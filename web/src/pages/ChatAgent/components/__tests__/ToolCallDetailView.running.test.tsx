/** A call opened while it runs shows what it was given and what it has printed, never that it has no result. */
import { screen, waitFor } from '@testing-library/react';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import '@testing-library/jest-dom';
import { ThemeProvider } from '@/contexts/ThemeContext';
import { renderWithProviders } from '@/test/utils';
import { ThreadCommandsContext } from '../commands/threadCommandsContext';
import ToolCallDetailView, { type ToolCallProcessRecord } from '../ToolCallDetailView';

const fetchCommandOutput = vi.hoisted(() => vi.fn());
vi.mock('../../utils/api', async (actual) => ({ ...(await actual<typeof import('../../utils/api')>()), fetchCommandOutput }));

const THREAD = '3f9a1c2e-7d10-4b2a-9c55-0e1f2a3b4c5d';
const call = (over: Partial<ToolCallProcessRecord> = {}): ToolCallProcessRecord => ({
  toolName: 'Bash',
  toolCall: { id: 'call_1', args: { command: 'python fetch.py' } },
  isInProgress: true,
  ...over,
});
const view = (proc: ToolCallProcessRecord, active = true) => (
  <ThemeProvider>
    <ThreadCommandsContext value={THREAD}><ToolCallDetailView toolCallProcess={proc} active={active} /></ThreadCommandsContext>
  </ThemeProvider>
);

beforeEach(() => { fetchCommandOutput.mockReset(); });

describe('a running call', () => {
  it('keeps what its command printed once that ends, until the result lands', async () => {
    fetchCommandOutput.mockResolvedValueOnce({ running: true, output: 'row 1\n', truncated: false });
    fetchCommandOutput.mockResolvedValue({ running: false, output: '', truncated: false });
    renderWithProviders(view(call()));
    await screen.findByLabelText('Output');
    await waitFor(() => expect(fetchCommandOutput.mock.calls.length).toBeGreaterThan(1), { timeout: 4000 });
    expect(screen.getByLabelText('Output')).toHaveTextContent('row 1');
  });

  it('shows nothing an earlier call of its id printed', async () => {
    fetchCommandOutput.mockResolvedValueOnce({ running: true, output: 'earlier\n', truncated: false });
    const first = renderWithProviders(view(call()));
    expect(await screen.findByText(/earlier/)).toBeInTheDocument();
    first.rerender(<ThemeProvider>{null}</ThemeProvider>);
    await new Promise((r) => setTimeout(r, 0));
    fetchCommandOutput.mockReturnValue(new Promise(() => {}));
    first.rerender(view(call()));
    expect(screen.queryByText(/earlier/)).not.toBeInTheDocument();
  });

  it('says it waits for the user while its turn does, with no clock and no read', () => {
    renderWithProviders(view(call({ isPaused: true })));
    expect(screen.getByText('Waiting for you')).toBeInTheDocument();
    expect(screen.queryByText('Running')).not.toBeInTheDocument();
    expect(fetchCommandOutput).not.toHaveBeenCalled();
  });

  it('shows its command and its output so far, then its result in the same box', async () => {
    fetchCommandOutput.mockResolvedValue({ running: true, output: 'row 1\n', truncated: false, elapsed_s: 3 });
    const { rerender } = renderWithProviders(view(call({ _agent: 'task:abc' })));
    expect(screen.getByText('Running')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Input' })).toHaveAttribute('aria-expanded', 'true');
    const box = await screen.findByLabelText('Output');
    expect(box).toHaveTextContent('row 1');
    expect(fetchCommandOutput).toHaveBeenCalledWith(THREAD, { toolCallId: 'call_1', agent: 'task:abc' }, expect.anything());

    rerender(view(call({ isInProgress: false, isComplete: true, toolCallResult: { content: 'row 1\nrow 2' } })));
    expect(screen.getByLabelText('Output')).toBe(box);
    expect(box).toHaveTextContent('row 1 row 2');
    expect(screen.queryByText('Running')).not.toBeInTheDocument();
  });

  it('reads the command it waits on again, by that command', async () => {
    fetchCommandOutput.mockResolvedValue({ running: true, output: 'row 9\n', truncated: false });
    renderWithProviders(view(call({ _agent: 'task:abc', toolCall: { id: 'c2', args: { wait_for: 'bg-7' } } })));
    expect(await screen.findByLabelText('Output')).toHaveTextContent('row 9');
    expect(fetchCommandOutput).toHaveBeenCalledWith(THREAD, { commandId: 'bg-7' }, expect.anything());
  });

  it('says nothing is printed yet', async () => {
    fetchCommandOutput.mockResolvedValue({ running: true, output: '', truncated: false });
    renderWithProviders(view(call()));
    expect(await screen.findByText(/Nothing printed yet/)).toBeInTheDocument();
  });

  it('promises only the result when the output cannot be read', async () => {
    fetchCommandOutput.mockRejectedValue(Object.assign(new Error('Not Found'), { response: { status: 404 } }));
    renderWithProviders(view(call()));
    expect(await screen.findByText(/when it finishes/)).toBeInTheDocument();
  });

  it('reads nothing while its panel is out of sight', async () => {
    renderWithProviders(view(call(), false));
    await waitFor(() => expect(screen.getByText('Running')).toBeInTheDocument());
    expect(fetchCommandOutput).not.toHaveBeenCalled();
  });

  it('shows what any other tool was given', () => {
    renderWithProviders(view(call({ toolName: 'Read', toolCall: { id: 'c', args: { file_path: 'notes.md' } } })));
    expect(screen.getByText('Running')).toBeInTheDocument();
    expect(screen.getByText('notes.md')).toBeInTheDocument();
    expect(screen.queryByText('No result content')).not.toBeInTheDocument();
  });

  it('shows what a fetch is looking for on its page', () => {
    renderWithProviders(view(call({ toolName: 'WebFetch', toolCall: { id: 'c', args: { url: 'https://example.com/a', prompt: 'The gross margin guidance' } } })));
    expect(screen.getByText('Running')).toBeInTheDocument();
    expect(screen.getByRole('link')).toHaveAttribute('href', 'https://example.com/a');
    expect(screen.getByText('The gross margin guidance')).toBeInTheDocument();
  });

  it('shows a search in the card its results fill, with no count yet', () => {
    renderWithProviders(view(call({ toolName: 'WebSearch', toolCall: { id: 'c', args: { query: 'fed minutes' } } })));
    expect(screen.getByText('Running')).toBeInTheDocument();
    expect(screen.getByText('fed minutes')).toBeInTheDocument();
    expect(screen.queryByText(/results?$/)).not.toBeInTheDocument();
  });
});

it('a command that moved to the background shows its own output, not the note that it moved', async () => {
  fetchCommandOutput.mockResolvedValue({ running: false, output: 'cache written\n', truncated: false });
  renderWithProviders(view(call({
    isInProgress: false, isComplete: true, toolCallResult: { content: 'Moved to the background', artifact: { command_id: 'bg-1' } },
  })));
  expect(await screen.findByText(/cache written/)).toBeInTheDocument();
  expect(fetchCommandOutput).toHaveBeenCalledWith(THREAD, { commandId: 'bg-1' }, expect.anything());
});

it('a command a subagent set aside shows its output while it runs, and its note once it cannot be read', async () => {
  const setAside = call({
    _agent: 'task:abc', isInProgress: false, isComplete: true, toolCallResult: { content: 'Set aside', artifact: { command_id: 'bg-1', set_aside: true } },
  });
  fetchCommandOutput.mockResolvedValue({ running: true, output: 'row 3\n', truncated: false });
  const { unmount } = renderWithProviders(view(setAside));
  expect(await screen.findByText(/row 3/)).toBeInTheDocument();
  unmount();
  fetchCommandOutput.mockRejectedValue(Object.assign(new Error('Not Found'), { response: { status: 404 } }));
  renderWithProviders(view(setAside));
  expect(await screen.findByText(/Set aside/)).toBeInTheDocument();
});

describe('a call stopped before it answered', () => {
  const nothing = { running: false, output: '', truncated: false };
  const stopped = (over: Partial<ToolCallProcessRecord> = {}) => call({ isInProgress: false, isComplete: true, ...over });
  // What the runtime leaves on it once the thread takes its next turn.
  const LEFT = 'Tool call Bash with id call_1 did not complete - no result was recorded. It may have been cancelled or interrupted.';

  it('keeps what was watched, then shows all its command printed', async () => {
    fetchCommandOutput.mockResolvedValue({ running: true, output: 'row 1\n', truncated: false });
    const { rerender } = renderWithProviders(view(call()));
    const box = await screen.findByLabelText('Output');
    fetchCommandOutput.mockResolvedValue({ running: false, output: 'row 1\nrow 2\n', truncated: false });
    rerender(view(stopped()));
    expect(box).toHaveTextContent('row 1');
    await waitFor(() => expect(box).toHaveTextContent('row 1 row 2'), { timeout: 4000 });
    expect(screen.getByLabelText('Output')).toBe(box);
    expect(screen.getByText('Stopped before it finished.')).toBeInTheDocument();
    expect(fetchCommandOutput).toHaveBeenLastCalledWith(THREAD, { toolCallId: 'call_1', agent: 'main' }, expect.objectContaining({ ended: true }));
  });

  it('keeps what was watched when its log is gone', async () => {
    fetchCommandOutput.mockResolvedValue({ running: true, output: 'row 1\n', truncated: false });
    const { rerender } = renderWithProviders(view(call()));
    await screen.findByLabelText('Output');
    fetchCommandOutput.mockResolvedValue(nothing);
    rerender(view(stopped()));
    expect(await screen.findByText('Stopped before it finished.', undefined, { timeout: 4000 })).toBeInTheDocument();
    expect(screen.getByLabelText('Output')).toHaveTextContent('row 1');
  });

  it.each([['at once', undefined], ['after the next turn', { content: LEFT }]])('shows what it printed, opened %s', async (_, toolCallResult) => {
    fetchCommandOutput.mockResolvedValue({ running: false, output: 'row 1\n', truncated: false });
    renderWithProviders(view(stopped({ toolCallResult })));
    expect(screen.queryByText('No result came back.')).not.toBeInTheDocument();
    expect(await screen.findByText(/row 1/)).toBeInTheDocument();
    expect(screen.getByText('Stopped before it finished.')).toBeInTheDocument();
    expect(screen.queryByText(/did not complete/)).not.toBeInTheDocument();
  });

  it.each(['read while it ran', 'stopped before any read'])('leaves nothing on a later call given its id, open in the same panel and %s', async (when) => {
    fetchCommandOutput.mockResolvedValue({ running: false, output: 'earlier\n', truncated: false });
    const { rerender } = renderWithProviders(view(stopped()));
    expect(await screen.findByText(/earlier/)).toBeInTheDocument();
    fetchCommandOutput.mockClear();
    fetchCommandOutput.mockResolvedValue({ running: false, output: '', truncated: false });
    rerender(view(call()));
    expect(screen.queryByText(/earlier/)).not.toBeInTheDocument();
    if (when === 'read while it ran') await waitFor(() => expect(fetchCommandOutput).toHaveBeenCalled(), { timeout: 4000 });
    rerender(view(stopped()));
    expect(await screen.findByText('No result came back.', {}, { timeout: 4000 })).toBeInTheDocument();
    expect(screen.queryByText(/earlier/)).not.toBeInTheDocument();
  });

  it('says no result came back once nothing is found, or the read fails', async () => {
    fetchCommandOutput.mockResolvedValue(nothing);
    const { unmount } = renderWithProviders(view(stopped()));
    expect(await screen.findByText('No result came back.')).toBeInTheDocument();
    expect(screen.queryByText('Stopped before it finished.')).not.toBeInTheDocument();
    unmount();
    fetchCommandOutput.mockRejectedValue(new Error('down'));
    renderWithProviders(view(stopped()));
    expect(await screen.findByText('No result came back.')).toBeInTheDocument();
  });

  it('asks again only now and then while the read keeps failing', async () => {
    vi.useFakeTimers();
    try {
      fetchCommandOutput.mockRejectedValue(new Error('down'));
      renderWithProviders(view(stopped()));
      await vi.advanceTimersByTimeAsync(14_000);
      expect(fetchCommandOutput).toHaveBeenCalledTimes(1);
      await vi.advanceTimersByTimeAsync(2_000);
      expect(fetchCommandOutput).toHaveBeenCalledTimes(2);
    } finally {
      vi.useRealTimers();
    }
  });

  it('while it waited on a command again shows that command\'s output', async () => {
    fetchCommandOutput.mockResolvedValue({ running: false, output: 'row 9\n', truncated: false });
    renderWithProviders(view(stopped({ _agent: 'task:abc', toolCall: { id: 'c2', args: { wait_for: 'bg-7' } } })));
    expect(await screen.findByText(/row 9/)).toBeInTheDocument();
    expect(screen.getByText('Stopped before it finished.')).toBeInTheDocument();
    expect(fetchCommandOutput).toHaveBeenCalledWith(THREAD, { commandId: 'bg-7' }, expect.anything());
  });

  it('is not one whose command printed such a line of another call', () => {
    renderWithProviders(view(stopped({ toolCallResult: { content: `${LEFT.replace('call_1', 'call_9')}\nrow 1` } })));
    expect(screen.getByText(/row 1/)).toBeInTheDocument();
    expect(fetchCommandOutput).not.toHaveBeenCalled();
  });

  it('of any other tool never shows the line the runtime left', () => {
    renderWithProviders(view(stopped({ toolName: 'Grep', toolCall: { id: 'call_1', args: { pattern: 'x' } }, toolCallResult: { content: LEFT } })));
    expect(screen.getByText('No result came back.')).toBeInTheDocument();
    expect(fetchCommandOutput).not.toHaveBeenCalled();
  });
});

it('output holding a code fence stays one block', () => {
  renderWithProviders(view(call({ isInProgress: false, isComplete: true, toolCallResult: { content: 'a\n```\n# not a heading' } })));
  expect(screen.queryByRole('heading')).not.toBeInTheDocument();
  expect(document.querySelectorAll('pre')).toHaveLength(1);
  expect(document.querySelector('pre')).toHaveTextContent('a ``` # not a heading');
});
