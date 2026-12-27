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

it('a call cut off before it answered says so', () => {
  renderWithProviders(view(call({ isInProgress: false, isComplete: true })));
  expect(screen.getByText('No result came back.')).toBeInTheDocument();
});

it('output holding a code fence stays one block', () => {
  renderWithProviders(view(call({ isInProgress: false, isComplete: true, toolCallResult: { content: 'a\n```\n# not a heading' } })));
  expect(screen.queryByRole('heading')).not.toBeInTheDocument();
  expect(document.querySelectorAll('pre')).toHaveLength(1);
  expect(document.querySelector('pre')).toHaveTextContent('a ``` # not a heading');
});
