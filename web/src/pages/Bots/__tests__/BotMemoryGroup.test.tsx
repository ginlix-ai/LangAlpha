/**
 * What a bot has learned, on its settings page: a row for each file named as a
 * person would name it, an edit saved over the version it was begun from, a
 * draft that outlives the bot saving or deleting the same file, clearing only
 * once confirmed, and nothing to change for someone who may only read it.
 */
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import '@testing-library/jest-dom';
import { QueryClientProvider } from '@tanstack/react-query';
import type { BotMemoryFile } from '@/types/botMemory';
import { botsClient } from '@/pages/ChatAgent/components/bots/__tests__/fixtures';
import { BotMemoryGroup } from '../BotMemoryGroup';

vi.mock('@/api/botMemory', () => ({
  getBotMemory: vi.fn(), putBotMemoryFile: vi.fn(), deleteBotMemoryFile: vi.fn(), clearBotMemory: vi.fn(),
}));
import { clearBotMemory, deleteBotMemoryFile, getBotMemory, putBotMemoryFile } from '@/api/botMemory';

const OWNER = { botId: 'b1', shared: false };
const TIMING = 'memory/feedback_brief_timing.md';
const OPEN_WORK: BotMemoryFile = { key: 'open_work.md', content: 'Following the launch.', modified_at: 'n1' };
const LIST: BotMemoryFile = {
  key: 'memory/memory.md', content: '- [Brief timing](feedback_brief_timing.md): at 7\n- [Old](gone.md): gone', modified_at: 'l1',
};
const LESSON: BotMemoryFile = {
  key: TIMING, content: '---\nname: Brief timing\ndescription: Send it at 7\n---\n\nSend the brief at 7.', modified_at: 't1',
};
const PLAIN: BotMemoryFile = { key: 'memory/project_launch-notes.md', content: 'Short notes.', modified_at: null };

const holds = (...files: BotMemoryFile[]) => vi.mocked(getBotMemory).mockResolvedValue({ files, truncated: false });
const refused = (status: number, type: string) => Object.assign(new Error('refused'), {
  response: { status, data: { detail: { type, message: 'refused' } }, headers: {} },
});

function renderGroup(props: { shared?: boolean; editable?: boolean } = {}) {
  render(
    <QueryClientProvider client={botsClient()}>
      <BotMemoryGroup botId="b1" name="Scout" {...props} />
    </QueryClientProvider>,
  );
}

const row = (name: RegExp) => screen.findByRole('button', { name });
async function openRow(name: RegExp): Promise<HTMLElement> {
  const button = await row(name);
  fireEvent.click(button);
  return button.closest<HTMLElement>('[data-testid="bot-memory-file"]')!;
}
async function editLesson(text: string): Promise<HTMLTextAreaElement> {
  const item = await openRow(/^Brief timing/);
  fireEvent.click(within(item).getByRole('button', { name: 'Edit' }));
  const field = within(item).getByRole<HTMLTextAreaElement>('textbox');
  fireEvent.change(field, { target: { value: text } });
  return field;
}

beforeEach(() => {
  vi.clearAllMocks();
  holds(OPEN_WORK, LIST, LESSON, PLAIN);
});

describe('BotMemoryGroup', () => {
  it('names each row for a person, never by its path, and unfolds it to read', async () => {
    renderGroup();
    await row(/^Open work/);
    expect(screen.getAllByTestId('bot-memory-file').map((item) => within(item).getByRole('button').textContent)).toEqual([
      expect.stringMatching(/^Open work/), expect.stringMatching(/^What it reads first/),
      expect.stringMatching(/^Brief timingSend it at 7/), expect.stringMatching(/^Launch notes/),
    ]);
    const item = await openRow(/^Brief timing/);
    expect(within(item).getByText('Send the brief at 7.')).toBeInTheDocument();
    expect(item).not.toHaveTextContent('description:');
  });

  it('opens a lesson from the list, and leaves a link to one that is gone as text', async () => {
    renderGroup();
    const list = await openRow(/^What it reads first/);
    expect(within(list).queryByRole('link')).toBeNull();
    expect(within(list).queryByRole('button', { name: 'Old' })).toBeNull();
    fireEvent.click(within(list).getByRole('button', { name: 'Brief timing' }));
    expect(await screen.findByText('Send the brief at 7.')).toBeInTheDocument();
  });

  it('says how it learns while it has learned nothing', async () => {
    holds();
    renderGroup();
    expect(await screen.findByText(/^Nothing yet\. Tell Scout in its chat/)).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Clear memory' })).toBeNull();
  });

  it('saves an edit over the version it was begun from', async () => {
    vi.mocked(putBotMemoryFile).mockImplementation(async (_owner, file) => ({ ...file, modified_at: 't2' }));
    renderGroup();
    await editLesson('Send the brief at 8.');
    holds(OPEN_WORK, LIST, { ...LESSON, content: 'Send the brief at 8.', modified_at: 't2' }, PLAIN);
    fireEvent.click(screen.getByRole('button', { name: 'Save' }));
    await waitFor(() => expect(putBotMemoryFile).toHaveBeenCalledWith(
      OWNER, { key: TIMING, content: 'Send the brief at 8.', modified_at: 't1' },
    ));
    await waitFor(() => expect(screen.queryByRole('textbox')).toBeNull());
    expect(screen.getByText('Send the brief at 8.')).toBeInTheDocument();
  });

  it('keeps the draft when the bot saved the file meanwhile, with what is new in it', async () => {
    vi.mocked(putBotMemoryFile).mockRejectedValueOnce(refused(409, 'memory_changed'))
      .mockImplementationOnce(async (_owner, file) => ({ ...file, modified_at: 't3' }));
    renderGroup();
    const field = await editLesson(`${LESSON.content}\nMy own line.`);
    holds(OPEN_WORK, LIST, { ...LESSON, content: `${LESSON.content}\nNot on Fridays.`, modified_at: 't2' }, PLAIN);
    fireEvent.click(screen.getByRole('button', { name: 'Save' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('The memory changed while you were editing.');
    const merged = `${LESSON.content}\nMy own line.\nNot on Fridays.`;
    expect(field.value).toBe(merged);
    fireEvent.click(screen.getByRole('button', { name: 'Save' }));
    await waitFor(() => expect(putBotMemoryFile).toHaveBeenLastCalledWith(OWNER, { key: TIMING, content: merged, modified_at: 't2' }));
  });

  it('keeps the draft whole when the bot deleted the file meanwhile, until it is dropped', async () => {
    vi.mocked(putBotMemoryFile).mockRejectedValue(refused(409, 'memory_changed'));
    renderGroup();
    const mine = `${LESSON.content}\nMy own line.`;
    const field = await editLesson(mine);
    holds(OPEN_WORK, LIST, PLAIN);
    fireEvent.click(screen.getByRole('button', { name: 'Save' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('This was deleted while you were editing.');
    expect(field).toBeInTheDocument();
    expect(field.value).toBe(mine);
    fireEvent.click(screen.getByRole('button', { name: 'Save' }));
    await waitFor(() => expect(putBotMemoryFile).toHaveBeenLastCalledWith(OWNER, { key: TIMING, content: mine, modified_at: null }));
    fireEvent.click(screen.getByRole('button', { name: 'Cancel' }));
    await waitFor(() => expect(screen.queryByRole('button', { name: /^Brief timing/ })).toBeNull());
  });

  it('keeps the draft, and its version, when what changed cannot be read', async () => {
    vi.mocked(putBotMemoryFile).mockRejectedValue(refused(409, 'memory_changed'));
    renderGroup();
    const field = await editLesson('mine');
    vi.mocked(getBotMemory).mockRejectedValue(refused(403, 'refused'));
    fireEvent.click(screen.getByRole('button', { name: 'Save' }));
    expect(await screen.findByRole('alert')).toHaveTextContent("Couldn't save its memory. Try again.");
    expect(field.value).toBe('mine');
  });

  it('deletes one only once confirmed', async () => {
    vi.mocked(deleteBotMemoryFile).mockResolvedValue();
    renderGroup();
    const item = await openRow(/^Brief timing/);
    fireEvent.click(within(item).getByRole('button', { name: 'Delete' }));
    const dialog = await screen.findByRole('dialog');
    expect(dialog).toHaveTextContent("Scout forgets this. This can't be undone.");
    expect(deleteBotMemoryFile).not.toHaveBeenCalled();
    holds(OPEN_WORK, LIST, PLAIN);
    fireEvent.click(within(dialog).getByRole('button', { name: 'Delete' }));
    await waitFor(() => expect(deleteBotMemoryFile).toHaveBeenCalledWith(OWNER, TIMING));
    await waitFor(() => expect(item).not.toBeInTheDocument());
  });

  it('clears it all only once confirmed', async () => {
    vi.mocked(clearBotMemory).mockResolvedValue();
    renderGroup();
    fireEvent.click(await screen.findByRole('button', { name: 'Clear memory' }));
    const dialog = await screen.findByRole('dialog');
    expect(dialog).toHaveTextContent("This can't be undone.");
    expect(clearBotMemory).not.toHaveBeenCalled();
    holds();
    fireEvent.click(within(dialog).getByRole('button', { name: 'Clear memory' }));
    await waitFor(() => expect(clearBotMemory).toHaveBeenCalledWith(OWNER));
    expect(await screen.findByText(/^Nothing yet/)).toBeInTheDocument();
  });

  it('is only read by someone who may not change the bot', async () => {
    renderGroup({ shared: true, editable: false });
    const item = await openRow(/^Brief timing/);
    expect(within(item).getByText('Send the brief at 7.')).toBeInTheDocument();
    expect(screen.getByText(/Only people who can change it can teach it/)).toBeInTheDocument();
    for (const name of ['Edit', 'Delete', 'Clear memory']) expect(screen.queryByRole('button', { name })).toBeNull();
  });
});
