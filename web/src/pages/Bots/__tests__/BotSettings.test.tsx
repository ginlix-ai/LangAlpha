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
import type { Bot, BotOptions, BotPatch } from '@/types/bots';
import { queryKeys } from '@/lib/queryKeys';
import { botsClient, makeBot } from '@/pages/ChatAgent/components/bots/__tests__/fixtures';
import BotSettings from '../BotSettings';

vi.mock('@/api/bots', () => ({
  listBots: vi.fn(),
  listBotThreads: vi.fn(),
  createBot: vi.fn(),
  updateBot: vi.fn(),
  deleteBot: vi.fn(),
  uploadBotPhoto: vi.fn(),
}));
vi.mock('@/api/botMemory', () => ({ getBotMemory: vi.fn(async () => ({ files: [], truncated: false })) }));
vi.mock('@/hooks/useWorkspace', () => ({ useWorkspace: () => ({ data: { name: 'Research' } }) }));
vi.mock('@/components/botCharacter/BotStudio', () => ({
  BotStudio: ({ look, onChange, photoUpload }: {
    look: { kind: string };
    onChange: (look: unknown) => void;
    photoUpload?: { enabled: boolean; onUpload: (file: File) => unknown };
  }) => (
    <div>
      <button type="button" onClick={() => onChange({ ...look, hue: 'rose' })}>Make it rose</button>
      <button type="button" onClick={() => onChange({ ...look, hue: 'moss' })}>Make it moss</button>
      {photoUpload?.enabled && (
        <>
          <button type="button" onClick={() => void photoUpload.onUpload(new File(['x'], 'me.png', { type: 'image/png' }))}>Upload png</button>
          <button type="button" onClick={() => void photoUpload.onUpload(new File(['x'], 'me.txt', { type: 'text/plain' }))}>Upload text</button>
        </>
      )}
    </div>
  ),
}));
import { listBots, updateBot, uploadBotPhoto } from '@/api/bots';

const BOT = makeBot({ reach: 'workspace', workspace_id: 'ws-1', thread_id: null, description: 'Old words.' });

/** Each save's answer, settled by the test in any order. */
type Save = { patch: BotPatch; resolve: (bot: Bot) => void; reject: (err: unknown) => void };
let saves: Save[];

const refused = (status: number) => Object.assign(new Error('refused'), { response: { status, data: {} } });

const OPTIONS: BotOptions = {
  profiles: [
    { name: 'general', tool_words: ['web', 'code', 'shell'], switches: ['connectors'] },
    { name: 'area', tool_words: ['web', 'code', 'shell', 'area_data'], switches: ['connectors', 'brokerages'] },
  ],
  default_profile: 'area',
  photo_upload: false,
  photo_max_bytes: 5 * 1024 * 1024,
  photo_types: ['image/png'],
};
const GENERAL_ONLY: BotOptions = { ...OPTIONS, profiles: [OPTIONS.profiles[0]], default_profile: 'general' };

/** `options: null` leaves the options unread. */
function renderPage({ bot = BOT, options = GENERAL_ONLY }: { bot?: Bot; options?: BotOptions | null } = {}) {
  vi.mocked(listBots).mockResolvedValue([bot]);
  const client = botsClient({ bots: [bot] });
  if (options) client.setQueryData(queryKeys.bots.options(), options);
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
  it("sends a bot's saves one at a time, and says a handle is taken when a later save follows it", async () => {
    renderPage();
    commit('Handle', 'scout-two');
    commit('Name', 'Scout Two');
    await waitFor(() => expect(saves).toHaveLength(1));
    await act(async () => { saves[0].reject(refused(409)); });
    await waitFor(() => expect(saves).toHaveLength(2));
    await act(async () => { saves[1].resolve({ ...BOT, name: 'Scout Two' }); });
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

  it("drops an older save's refusal once a newer save of the same row lands", async () => {
    renderPage({ options: OPTIONS });
    fireEvent.click(screen.getByRole('switch', { name: 'Shell' }));
    fireEvent.click(screen.getByRole('switch', { name: 'Brokerage accounts' }));
    await waitFor(() => expect(saves).toHaveLength(1));
    await act(async () => { saves[0].reject(refused(500)); });
    await waitFor(() => expect(saves).toHaveLength(2));
    await act(async () => { saves[1].resolve({ ...BOT, settings: { tools: { switches_off: ['brokerages'] } } }); });
    expect(screen.queryAllByRole('alert')).toHaveLength(0);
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

  describe('brief and tools', () => {
    const radio = (group: string, name: RegExp) => within(screen.getByRole('radiogroup', { name: group })).getByRole('radio', { name });

    it('shows no profile choice where the server runs one, but its tools', () => {
      renderPage();
      expect(screen.queryByRole('radiogroup', { name: 'Profile' })).toBeNull();
      expect(screen.getByRole('switch', { name: 'Web search and fetch' })).toBeInTheDocument();
      expect(screen.getByRole('radiogroup', { name: 'Tone' })).toBeInTheDocument();
    });

    it('shows no tools until the options are read', () => {
      renderPage({ options: null });
      expect(screen.queryByRole('switch', { name: 'Web search and fetch' })).toBeNull();
    });

    it('saves a profile, saving the default as none, and leaves what is off as it was', async () => {
      renderPage({ bot: { ...BOT, settings: { tools: { words_off: ['area_data'] } } }, options: OPTIONS });
      expect(radio('Profile', /^Area/)).toBeChecked();
      fireEvent.click(radio('Profile', /^General/));
      await waitFor(() => expect(saves).toHaveLength(1));
      expect(saves[0].patch).toEqual({ settings: { profile: 'general' } });
      expect(screen.getByText(/rebuilds its conversation's prompt once/)).toBeInTheDocument();
    });

    it('saves a tone, and Default as none', async () => {
      renderPage({ bot: { ...BOT, settings: { tone: 'warm' } } });
      fireEvent.click(radio('Tone', /^Formal/));
      await waitFor(() => expect(saves).toHaveLength(1));
      expect(saves[0].patch).toEqual({ settings: { tone: 'formal' } });
      await act(async () => { saves[0].resolve({ ...BOT, settings: { tone: 'formal' } }); });
      fireEvent.click(radio('Tone', /^Default/));
      await waitFor(() => expect(saves).toHaveLength(2));
      expect(saves[1].patch).toEqual({ settings: { tone: null } });
    });

    it("switches the profile's tools off and on, all on by default", async () => {
      renderPage({ options: OPTIONS });
      const names = ['Web search and fetch', 'Code and files', 'Shell', 'Area data', 'Connectors', 'Brokerage accounts'];
      for (const name of names) expect(screen.getByRole('switch', { name })).toHaveAttribute('aria-checked', 'true');
      fireEvent.click(screen.getByRole('switch', { name: 'Area data' }));
      await waitFor(() => expect(saves).toHaveLength(1));
      expect(saves[0].patch).toEqual({ settings: { tools: { words_off: ['area_data'] } } });
      // Shown off at once, before the server answers.
      expect(screen.getByRole('switch', { name: 'Area data' })).toHaveAttribute('aria-checked', 'false');
      const answer = (patch: BotPatch) => {
        const bot = { ...BOT, settings: { tools: patch.settings!.tools } };
        vi.mocked(listBots).mockResolvedValue([bot]);
        return bot;
      };
      await act(async () => { saves[0].resolve(answer(saves[0].patch)); });
      fireEvent.click(screen.getByRole('switch', { name: 'Connectors' }));
      await waitFor(() => expect(saves).toHaveLength(2));
      expect(saves[1].patch).toEqual({ settings: { tools: { words_off: ['area_data'], switches_off: ['connectors'] } } });
      await act(async () => { saves[1].resolve(answer(saves[1].patch)); });
      fireEvent.click(screen.getByRole('switch', { name: 'Area data' }));
      await waitFor(() => expect(saves).toHaveLength(3));
      expect(saves[2].patch).toEqual({ settings: { tools: { switches_off: ['connectors'] } } });
    });

    it('builds a quick second switch on the first, whichever answer lands first', async () => {
      renderPage({ options: OPTIONS });
      fireEvent.click(screen.getByRole('switch', { name: 'Shell' }));
      fireEvent.click(screen.getByRole('switch', { name: 'Brokerage accounts' }));
      await waitFor(() => expect(saves).toHaveLength(1));
      const both = { words_off: ['shell'], switches_off: ['brokerages'] };
      // The first answer, older than the second change, leaves it drawn.
      await act(async () => { saves[0].resolve({ ...BOT, settings: { tools: { words_off: ['shell'] } } }); });
      await waitFor(() => expect(saves).toHaveLength(2));
      expect(saves[1].patch).toEqual({ settings: { tools: both } });
      expect(screen.getByRole('switch', { name: 'Brokerage accounts' })).toHaveAttribute('aria-checked', 'false');
      expect(screen.getByRole('switch', { name: 'Shell' })).toHaveAttribute('aria-checked', 'false');
      vi.mocked(listBots).mockResolvedValue([{ ...BOT, settings: { tools: both } }]);
      await act(async () => { saves[1].resolve({ ...BOT, settings: { tools: both } }); });
      expect(screen.getByRole('switch', { name: 'Brokerage accounts' })).toHaveAttribute('aria-checked', 'false');
    });

    it("leaves out a word the bot's profile lacks", () => {
      renderPage({ bot: { ...BOT, settings: { profile: 'general' } }, options: OPTIONS });
      expect(screen.queryByRole('switch', { name: 'Area data' })).toBeNull();
      expect(screen.queryByRole('switch', { name: 'Brokerage accounts' })).toBeNull();
      expect(screen.getByRole('switch', { name: 'Shell' })).toBeInTheDocument();
    });
  });

  it('saves a run of quick look picks as one', async () => {
    renderPage();
    fireEvent.click(screen.getByRole('button', { name: 'Make it rose' }));
    fireEvent.click(screen.getByRole('button', { name: 'Make it moss' }));
    await waitFor(() => expect(saves).toHaveLength(1), { timeout: 2000 });
    expect(saves[0].patch).toEqual({ settings: { avatar: expect.objectContaining({ kind: 'character', hue: 'moss' }) } });
  });

  describe('the photo', () => {
    const PHOTO_ON: BotOptions = { ...GENERAL_ONLY, photo_upload: true };

    it('drops a pick still waiting when a photo goes up, so the wait cannot save over it', async () => {
      vi.mocked(uploadBotPhoto).mockResolvedValue({ ...BOT, settings: { avatar: { kind: 'photo', url: 'https://example.com/me.png' } } });
      renderPage({ options: PHOTO_ON });
      fireEvent.click(screen.getByRole('button', { name: 'Make it rose' }));
      fireEvent.click(screen.getByRole('button', { name: 'Upload png' }));
      await waitFor(() => expect(uploadBotPhoto).toHaveBeenCalledTimes(1));
      await act(async () => { await new Promise((r) => setTimeout(r, 800)); });
      expect(saves).toHaveLength(0);
    });

    it('clears a refused photo once a character save goes out', async () => {
      renderPage({ options: PHOTO_ON });
      fireEvent.click(screen.getByRole('button', { name: 'Upload text' }));
      expect(await screen.findByText('Use a JPEG, PNG, GIF or WebP image.')).toBeInTheDocument();
      fireEvent.click(screen.getByRole('button', { name: 'Make it rose' }));
      await waitFor(() => expect(saves).toHaveLength(1), { timeout: 2000 });
      expect(screen.queryByText('Use a JPEG, PNG, GIF or WebP image.')).toBeNull();
    });

    it('clears a refused character save once a photo goes up', async () => {
      vi.mocked(uploadBotPhoto).mockResolvedValue({ ...BOT, settings: { avatar: { kind: 'photo', url: 'https://example.com/me.png' } } });
      renderPage({ options: PHOTO_ON });
      fireEvent.click(screen.getByRole('button', { name: 'Make it rose' }));
      await waitFor(() => expect(saves).toHaveLength(1), { timeout: 2000 });
      await act(async () => { saves[0].reject(refused(500)); });
      expect(await screen.findAllByRole('alert')).toHaveLength(1);
      fireEvent.click(screen.getByRole('button', { name: 'Upload png' }));
      await waitFor(() => expect(screen.queryAllByRole('alert')).toHaveLength(0));
    });

    it("refuses a file the server would not take, before sending it", async () => {
      vi.mocked(uploadBotPhoto).mockClear();
      renderPage({ options: PHOTO_ON });
      fireEvent.click(screen.getByRole('button', { name: 'Upload text' }));
      expect(await screen.findByText('Use a JPEG, PNG, GIF or WebP image.')).toBeInTheDocument();
      expect(uploadBotPhoto).not.toHaveBeenCalled();
    });
  });
});
