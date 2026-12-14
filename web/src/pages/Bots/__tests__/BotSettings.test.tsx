/**
 * A bot's settings page saves each row on its own: a refused save reaches the
 * row that made it, however many saves went out after it, each row keeps its
 * own refusal, and a refused description keeps the person's words to try again.
 */
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { act, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import '@testing-library/jest-dom';
import { QueryClientProvider } from '@tanstack/react-query';
import { MemoryRouter, Route, Routes } from 'react-router';
import type { Bot, BotPatch } from '@/types/bots';
import { botsClient, makeBot } from '@/pages/ChatAgent/components/bots/__tests__/fixtures';
import BotSettings from '../BotSettings';

vi.mock('@/api/bots', () => ({
  listBots: vi.fn(),
  listBotThreads: vi.fn(),
  createBot: vi.fn(),
  updateBot: vi.fn(),
  deleteBot: vi.fn(),
}));
vi.mock('@/hooks/useWorkspace', () => ({ useWorkspace: () => ({ data: { name: 'Research' } }) }));
import { listBots, updateBot } from '@/api/bots';

const BOT = makeBot({ reach: 'workspace', workspace_id: 'ws-1', thread_id: null, description: 'Old words.' });

/** Each save's answer, settled by the test in any order. */
type Save = { patch: BotPatch; resolve: (bot: Bot) => void; reject: (err: unknown) => void };
let saves: Save[];

const refused = (status: number) => Object.assign(new Error('refused'), { response: { status, data: {} } });

function renderPage() {
  const client = botsClient({ bots: [BOT] });
  render(
    <QueryClientProvider client={client}>
      <MemoryRouter initialEntries={['/bots/b1']}>
        <Routes><Route path="/bots/:botId" element={<BotSettings />} /></Routes>
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

/** Types into a one-line field and leaves it, which saves it. */
function commit(label: string, value: string) {
  const field = screen.getByLabelText(label);
  fireEvent.change(field, { target: { value } });
  fireEvent.blur(field);
}

beforeEach(() => {
  saves = [];
  vi.mocked(listBots).mockResolvedValue([BOT]);
  vi.mocked(updateBot).mockImplementation((_id, patch) => new Promise((resolve, reject) => {
    saves.push({ patch, resolve, reject });
  }));
});

describe('BotSettings', () => {
  it('says a handle is taken when a later save went out before it was refused', async () => {
    renderPage();
    commit('Handle', 'scout-two');
    commit('Name', 'Scout Two');
    await waitFor(() => expect(saves).toHaveLength(2));
    await act(async () => {
      saves[0].reject(refused(409));
      saves[1].resolve({ ...BOT, name: 'Scout Two' });
    });
    expect(await screen.findByText('@scout-two is taken. Try another.')).toBeInTheDocument();
  });

  it("keeps each row's refusal", async () => {
    renderPage();
    commit('Name', 'Scout Two');
    await waitFor(() => expect(saves).toHaveLength(1));
    await act(async () => { saves[0].reject(refused(500)); });
    expect(await screen.findAllByRole('alert')).toHaveLength(1);

    const description = screen.getByLabelText('What it does');
    fireEvent.change(description, { target: { value: 'New words.' } });
    fireEvent.click(screen.getByRole('button', { name: 'Save' }));
    await waitFor(() => expect(saves).toHaveLength(2));
    await act(async () => { saves[1].reject(refused(500)); });
    await waitFor(() => expect(screen.getAllByRole('alert')).toHaveLength(2));
  });

  it("keeps a refused description's words, and its Save, to try again", async () => {
    renderPage();
    const description = screen.getByLabelText('What it does');
    fireEvent.change(description, { target: { value: 'New words.' } });
    fireEvent.click(screen.getByRole('button', { name: 'Save' }));
    await waitFor(() => expect(saves).toHaveLength(1));
    // Pending, the row reads as saved.
    expect(screen.queryByRole('button', { name: 'Save' })).toBeNull();
    await act(async () => { saves[0].reject(refused(500)); });
    await waitFor(() => expect(screen.getByLabelText('What it does')).toHaveValue('New words.'));
    expect(screen.getByRole('button', { name: 'Save' })).toBeEnabled();
    expect(within(screen.getByLabelText('What it does').parentElement!).getByRole('alert')).toBeInTheDocument();
  });

  it('settles a saved description', async () => {
    renderPage();
    const description = screen.getByLabelText('What it does');
    fireEvent.change(description, { target: { value: 'New words.  ' } });
    fireEvent.click(screen.getByRole('button', { name: 'Save' }));
    await waitFor(() => expect(saves).toHaveLength(1));
    expect(saves[0].patch).toEqual({ description: 'New words.' });
    // The list read again after the save has it too.
    vi.mocked(listBots).mockResolvedValue([{ ...BOT, description: 'New words.' }]);
    await act(async () => { saves[0].resolve({ ...BOT, description: 'New words.' }); });
    await waitFor(() => expect(screen.getByLabelText('What it does')).toHaveValue('New words.'));
    expect(screen.queryByRole('button', { name: 'Save' })).toBeNull();
  });
});
