/**
 * A workspace bot's settings: its rows save through the workspace-bots route,
 * its memory is read and written whole and says when it is too large,
 * starting it over asks first, an editor can move it to another workspace
 * they may make bots in, and anyone else reads it with every control off but
 * the calls to it.
 */
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import '@testing-library/jest-dom';
import { QueryClientProvider } from '@tanstack/react-query';
import { MemoryRouter, Route, Routes, useLocation } from 'react-router';
import { queryKeys } from '@/lib/queryKeys';
import type { BotOptions } from '@/types/bots';
import type { WorkspaceBot } from '@/types/workspaceBots';
import type { SharedWorkspaceList } from '@/types/sharedWorkspaces';
import { botsClient, makeBot } from '@/pages/ChatAgent/components/bots/__tests__/fixtures';
import SharedBotSettings from '../SharedBotSettings';

vi.mock('@/api/bots', () => ({ listBots: vi.fn(), getBotOptions: vi.fn(), uploadBotPhoto: vi.fn() }));
vi.mock('@/api/workspaceBots', () => ({
  listWorkspaceBots: vi.fn(), updateWorkspaceBot: vi.fn(), uploadWorkspaceBotPhoto: vi.fn(), deleteWorkspaceBot: vi.fn(),
  resetWorkspaceBot: vi.fn(), getWorkspaceBotMemory: vi.fn(), putWorkspaceBotMemory: vi.fn(), moveWorkspaceBot: vi.fn(),
  openWorkspaceBotChat: vi.fn(), createWorkspaceBot: vi.fn(),
}));
vi.mock('@/api/botMemory', () => ({
  getBotMemory: vi.fn(), putBotMemoryFile: vi.fn(), deleteBotMemoryFile: vi.fn(), clearBotMemory: vi.fn(),
}));
vi.mock('@/hooks/useAccount', () => ({
  useAccount: () => ({
    organization: { id: 'org-1', name: 'Acme' }, suspended: false, organizationName: 'Acme', organizationLabel: 'Acme',
    teams: [],
  }),
}));
vi.mock('@/components/botCharacter/BotStudio', () => ({
  BotStudio: ({ look, onChange }: { look: { kind: string }; onChange: (look: unknown) => void }) => (
    <button type="button" onClick={() => onChange({ ...look, hue: 'rose' })}>Make it rose</button>
  ),
}));
vi.mock('@/pages/ChatAgent/components/bots/BotPickers', () => ({
  BotModelMenu: ({ value, onChange }: { value: { model: string | null; effort: string | null }; onChange: (next: { model: string | null; effort: string | null }) => void }) => (
    <>
      <span data-testid="model-value">{`${value.model}/${value.effort}`}</span>
      <button type="button" onClick={() => onChange({ model: 'deepseek-pro', effort: null })}>Pick DeepSeek Pro</button>
    </>
  ),
}));
import { getBotMemory } from '@/api/botMemory';
import {
  deleteWorkspaceBot, getWorkspaceBotMemory, listWorkspaceBots, moveWorkspaceBot, putWorkspaceBotMemory,
  resetWorkspaceBot, updateWorkspaceBot,
} from '@/api/workspaceBots';

const OPTIONS: BotOptions = {
  profiles: [{ name: 'general', tool_words: ['web'], switches: [] }],
  default_profile: 'general',
  photo_upload: false,
  photo_max_bytes: 0,
  photo_types: [],
};

function shared(overrides: Partial<WorkspaceBot> = {}): WorkspaceBot {
  return {
    ...makeBot({ bot_id: 'sb-1', name: 'Desk Scout', handle: 'desk-scout', reach: 'workspace', workspace_id: 'ws-desk' }),
    workspace: { workspace_id: 'ws-desk', name: 'Desk' },
    can_edit: true,
    // The bot is no single thread; its model is its own.
    thread_id: null,
    thread_workspace_id: null,
    conversation: null,
    llm_model: null,
    reasoning_effort: null,
    ...overrides,
  };
}

const entry = (id: string, name: string) => ({ workspace: { workspace_id: id, name }, shared: {} });
const WORKSPACES = {
  workspaces: [entry('ws-desk', 'Desk'), entry('ws-macro', 'Macro'), entry('ws-quiet', 'Quiet')],
  can_create: false,
} as unknown as SharedWorkspaceList;

function Where() {
  return <div data-testid="where">{useLocation().pathname}</div>;
}

function renderPage(bot: WorkspaceBot = shared(), mayMake: string[] = ['ws-desk', 'ws-macro']) {
  const res = { bots: [bot], may_make: { workspace_ids: mayMake } };
  vi.mocked(listWorkspaceBots).mockResolvedValue(res);
  const client = botsClient({ bots: [] });
  client.setQueryData(queryKeys.features.list(), {
    features: [{ key: 'bots', enabled: true }, { key: 'workspace_bots', enabled: true }, { key: 'shared_workspaces', enabled: true }],
  });
  client.setQueryData(queryKeys.workspaceBots.list(), res);
  client.setQueryData(queryKeys.sharedWorkspaces.list(), WORKSPACES);
  client.setQueryData(queryKeys.bots.options(), OPTIONS);
  render(
    <QueryClientProvider client={client}>
      <MemoryRouter initialEntries={[`/chat/workspace-bots/${bot.bot_id}`]}>
        <Routes>
          <Route path="/chat/workspace-bots/:botId" element={<SharedBotSettings />} />
          <Route path="*" element={<Where />} />
        </Routes>
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

const memoryField = () => screen.findByTestId('shared-bot-memory') as Promise<HTMLTextAreaElement>;

beforeEach(() => {
  vi.clearAllMocks();
  vi.mocked(getBotMemory).mockResolvedValue({ files: [], truncated: false });
  vi.mocked(getWorkspaceBotMemory).mockResolvedValue({ workspace_id: 'w1', content: '# Desk\n- Ana likes short notes.', modified_at: null });
  vi.mocked(updateWorkspaceBot).mockImplementation(async (_id, patch) => ({ ...shared(), ...patch } as WorkspaceBot));
});

describe('SharedBotSettings', () => {
  it('opens the calls to it', async () => {
    renderPage();
    fireEvent.click(await screen.findByTestId('shared-bot-open-calls'));
    expect(screen.getByTestId('where')).toHaveTextContent('/chat/bots/sb-1/calls');
  });

  it('shows the saved model and effort off the bot itself, and a pick at once', async () => {
    renderPage(shared({ llm_model: 'claude-opus', reasoning_effort: 'high' }));
    expect(await screen.findByTestId('model-value')).toHaveTextContent('claude-opus/high');
    vi.mocked(updateWorkspaceBot).mockReturnValue(new Promise(() => {}));
    fireEvent.click(screen.getByRole('button', { name: 'Pick DeepSeek Pro' }));
    await waitFor(() => expect(screen.getByTestId('model-value')).toHaveTextContent('deepseek-pro/null'));
    expect(updateWorkspaceBot).toHaveBeenCalledWith('sb-1', { model: 'deepseek-pro', effort: null });
  });

  it('says where it lives and who changes it, with no seats or reach', async () => {
    renderPage();
    expect(screen.getByText(/In Desk/)).toBeInTheDocument();
    expect(screen.getByText('Workspace')).toBeInTheDocument();
    expect(screen.getByText('It runs in Desk, on its computer, for everyone there.')).toBeInTheDocument();
    expect(screen.getByText('Who can change it')).toBeInTheDocument();
    expect(screen.getByText("Managers of Desk and its maker")).toBeInTheDocument();
    expect(screen.queryByText('Reach')).toBeNull();
    expect(screen.getByText(/The workspace memory of Desk/)).toBeInTheDocument();
    expect(await memoryField()).toBeInTheDocument();
  });

  it("keeps the bot's own memory apart from the workspace's", async () => {
    vi.mocked(getBotMemory).mockResolvedValue({
      files: [{ key: 'memory/feedback_brief_timing.md', content: 'Send the brief at 7.', modified_at: 't1' }], truncated: false,
    });
    renderPage();
    const own = screen.getByRole('region', { name: 'Memory' });
    expect(own).toHaveTextContent('Only people who can change it can teach it');
    expect(await within(own).findByRole('button', { name: /Brief timing/ })).toBeInTheDocument();
    expect(getBotMemory).toHaveBeenCalledWith({ botId: 'sb-1', shared: true }, expect.anything());
    const workspace = screen.getByRole('region', { name: 'Workspace memory' });
    expect(workspace).toHaveTextContent('It stays there if the bot moves.');
    expect(within(workspace).getByTestId('shared-bot-memory')).toBeInTheDocument();
  });

  it('saves a row, and its model, through the workspace route', async () => {
    renderPage();
    const name = screen.getByLabelText('Name');
    fireEvent.change(name, { target: { value: 'Desk Lead' } });
    fireEvent.blur(name);
    await waitFor(() => expect(updateWorkspaceBot).toHaveBeenCalledWith('sb-1', { name: 'Desk Lead' }));
    fireEvent.click(screen.getByRole('button', { name: 'Pick DeepSeek Pro' }));
    await waitFor(() => expect(updateWorkspaceBot).toHaveBeenCalledWith('sb-1', { model: 'deepseek-pro' }));
  });

  it('reads its memory and saves it whole', async () => {
    vi.mocked(putWorkspaceBotMemory).mockImplementation(async (_id, content, workspace_id) => ({ workspace_id, content, modified_at: '2026-12-19T10:00:00Z' }));
    renderPage();
    const field = await memoryField();
    await waitFor(() => expect(field.value).toBe('# Desk\n- Ana likes short notes.'));
    fireEvent.change(field, { target: { value: '# Desk\n- Ana likes bullet points.' } });
    fireEvent.click(screen.getByRole('button', { name: 'Save' }));
    await waitFor(() => expect(putWorkspaceBotMemory).toHaveBeenCalledWith('sb-1', '# Desk\n- Ana likes bullet points.', 'w1', null));
    await waitFor(() => expect(screen.queryByRole('button', { name: 'Save' })).toBeNull());
    expect(field.value).toBe('# Desk\n- Ana likes bullet points.');
  });

  it('drops the draft and says so when the bot moved before the save', async () => {
    vi.mocked(putWorkspaceBotMemory).mockRejectedValue(Object.assign(new Error('Request failed with status code 409'), {
      response: { status: 409, data: { detail: { type: 'bot_moved', message: 'moved' } }, headers: {} },
    }));
    renderPage();
    const field = await memoryField();
    await waitFor(() => expect(field.value).not.toBe(''));
    fireEvent.change(field, { target: { value: 'my draft' } });
    fireEvent.click(screen.getByRole('button', { name: 'Save' }));
    await waitFor(() => expect(putWorkspaceBotMemory).toHaveBeenCalledWith('sb-1', 'my draft', 'w1', null));
    expect(await screen.findByRole('alert')).toHaveTextContent('This bot moved to Desk. Your draft was not saved.');
    await waitFor(() => expect(screen.queryByRole('button', { name: 'Save' })).toBeNull());
    await waitFor(() => expect((screen.getByTestId('shared-bot-memory') as HTMLTextAreaElement).value).not.toBe('my draft'));
  });

  it('brings what the bot saved meanwhile into the draft instead of saving over it', async () => {
    vi.mocked(putWorkspaceBotMemory).mockRejectedValueOnce(Object.assign(new Error('Request failed with status code 409'), {
      response: { status: 409, data: { detail: { type: 'memory_changed', message: 'changed' } }, headers: {} },
    })).mockImplementationOnce(async (_id, content, workspace_id) => ({ workspace_id, content, modified_at: 't2' }));
    vi.mocked(getWorkspaceBotMemory).mockResolvedValue({
      workspace_id: 'w1', content: '# Desk\r\n- Ana likes short notes.\r\n- Launches need a review.', modified_at: null,
    });
    renderPage();
    const field = await memoryField();
    await waitFor(() => expect(field.value).not.toBe(''));
    fireEvent.change(field, { target: { value: '# Desk\n- Ana likes bullet points.\n- Launches need a review.' } });
    vi.mocked(getWorkspaceBotMemory).mockResolvedValue({
      workspace_id: 'w1', content: '# Desk\n- Ana likes short notes.\n- Friday is out for launches.', modified_at: 't1',
    });
    fireEvent.click(screen.getByRole('button', { name: 'Save' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('The memory changed while you were editing.');
    // The bot's new line in, the one it dropped out, and the editor's own kept.
    const merged = '# Desk\n- Ana likes bullet points.\n- Friday is out for launches.';
    expect(field.value).toBe(merged);
    fireEvent.click(screen.getByRole('button', { name: 'Save' }));
    await waitFor(() => expect(putWorkspaceBotMemory).toHaveBeenLastCalledWith('sb-1', merged, 'w1', 't1'));
    await waitFor(() => expect(screen.queryByRole('button', { name: 'Save' })).toBeNull());
  });

  it('saves what was typed while an earlier save was on its way over that save', async () => {
    let land!: (memory: { workspace_id: string; content: string; modified_at: string }) => void;
    vi.mocked(putWorkspaceBotMemory)
      .mockImplementationOnce(() => new Promise((resolve) => { land = resolve; }))
      .mockImplementationOnce(async (_id, content, workspace_id) => ({ workspace_id, content, modified_at: 't2' }));
    renderPage();
    const field = await memoryField();
    await waitFor(() => expect(field.value).not.toBe(''));
    fireEvent.change(field, { target: { value: 'one' } });
    fireEvent.click(screen.getByRole('button', { name: 'Save' }));
    await waitFor(() => expect(putWorkspaceBotMemory).toHaveBeenCalledTimes(1));
    fireEvent.change(field, { target: { value: 'one\ntwo' } });
    land({ workspace_id: 'w1', content: 'one', modified_at: 't1' });
    await waitFor(() => expect(screen.getByRole('button', { name: 'Save' })).toBeEnabled());
    fireEvent.click(screen.getByRole('button', { name: 'Save' }));
    await waitFor(() => expect(putWorkspaceBotMemory).toHaveBeenLastCalledWith('sb-1', 'one\ntwo', 'w1', 't1'));
  });

  it('leaves a draft opened while an earlier save was on its way at the text it began from', async () => {
    // Else its save would pass for one made over the earlier save, and undo it.
    let land!: (memory: { workspace_id: string; content: string; modified_at: string }) => void;
    vi.mocked(putWorkspaceBotMemory)
      .mockImplementationOnce(() => new Promise((resolve) => { land = resolve; }))
      .mockImplementationOnce(async (_id, content, workspace_id) => ({ workspace_id, content, modified_at: 't2' }));
    renderPage();
    const field = await memoryField();
    await waitFor(() => expect(field.value).not.toBe(''));
    const begun = field.value;
    fireEvent.change(field, { target: { value: `${begun}\none` } });
    fireEvent.click(screen.getByRole('button', { name: 'Save' }));
    await waitFor(() => expect(putWorkspaceBotMemory).toHaveBeenCalledTimes(1));
    const read = vi.mocked(putWorkspaceBotMemory).mock.calls[0][3];
    fireEvent.click(screen.getByRole('button', { name: 'Cancel' }));
    fireEvent.change(field, { target: { value: `${begun}\ntwo` } });
    land({ workspace_id: 'w1', content: `${begun}\none`, modified_at: 't1' });
    await waitFor(() => expect(screen.getByRole('button', { name: 'Save' })).toBeEnabled());
    fireEvent.click(screen.getByRole('button', { name: 'Save' }));
    await waitFor(() => expect(putWorkspaceBotMemory).toHaveBeenLastCalledWith('sb-1', `${begun}\ntwo`, 'w1', read));
  });

  it("says the memory's size limit, before sending and when the server refuses it", async () => {
    vi.mocked(putWorkspaceBotMemory).mockRejectedValue(Object.assign(new Error('Request failed with status code 413'), {
      response: { status: 413, data: { detail: 'Text can be at most 262144 bytes.' }, headers: {} },
    }));
    renderPage();
    const field = await memoryField();
    await waitFor(() => expect(field.value).not.toBe(''));
    const limit = 'Memory can be at most 256 KB. Shorten it and save again.';

    fireEvent.change(field, { target: { value: 'x'.repeat(256 * 1024 + 1) } });
    expect(screen.getByRole('alert')).toHaveTextContent(limit);
    expect(screen.getByRole('button', { name: 'Save' })).toBeDisabled();

    fireEvent.change(field, { target: { value: 'short' } });
    expect(screen.queryByRole('alert')).toBeNull();
    fireEvent.click(screen.getByRole('button', { name: 'Save' }));
    expect(await screen.findByRole('alert')).toHaveTextContent(limit);
    expect(field.value).toBe('short');
  });

  it('starts it over only once confirmed, saying the memory stays', async () => {
    vi.mocked(resetWorkspaceBot).mockResolvedValue(shared({ thread_id: 't-fresh' }));
    renderPage();
    fireEvent.click(screen.getByRole('button', { name: 'Start over' }));
    const dialog = await screen.findByRole('dialog');
    expect(dialog).toHaveTextContent("Its own memory, the workspace's memory and everyone's own chats with it are kept.");
    expect(resetWorkspaceBot).not.toHaveBeenCalled();
    fireEvent.click(within(dialog).getByRole('button', { name: 'Start over' }));
    await waitFor(() => expect(resetWorkspaceBot).toHaveBeenCalledWith('sb-1'));
    expect(await screen.findByRole('status')).toHaveTextContent('Started over.');
  });

  it('deletes it only once confirmed, then leaves for chat', async () => {
    vi.mocked(deleteWorkspaceBot).mockResolvedValue();
    renderPage();
    fireEvent.click(screen.getByRole('button', { name: 'Delete bot' }));
    fireEvent.click(within(await screen.findByRole('dialog')).getByRole('button', { name: 'Delete bot' }));
    await waitFor(() => expect(deleteWorkspaceBot).toHaveBeenCalledWith('sb-1'));
    await waitFor(() => expect(screen.getByTestId('where')).toHaveTextContent('/chat'));
  });

  describe('moving it', () => {
    const openMove = async () => {
      fireEvent.click(screen.getByTestId('workspace-bot-move'));
      return screen.findByRole('dialog');
    };

    it('offers only the other workspaces they may make bots in, and says what stays', async () => {
      renderPage();
      const dialog = await openMove();
      expect(dialog).toHaveTextContent('Its own memory goes with it. Its conversations stay in Desk, except');
      const select = within(dialog).getByTestId('move-bot-target') as HTMLSelectElement;
      const names = Array.from(select.options).map((o) => o.textContent);
      // Not Desk (where it is), not Quiet (they may not make bots there).
      expect(names).toEqual(['Choose a workspace', 'Macro']);
      expect(within(dialog).getByRole('button', { name: 'Move' })).toBeDisabled();
    });

    it('moves it to the picked workspace', async () => {
      vi.mocked(moveWorkspaceBot).mockResolvedValue(shared({ workspace: { workspace_id: 'ws-macro', name: 'Macro' } }));
      renderPage();
      const dialog = await openMove();
      fireEvent.change(within(dialog).getByTestId('move-bot-target'), { target: { value: 'ws-macro' } });
      fireEvent.click(within(dialog).getByRole('button', { name: 'Move' }));
      await waitFor(() => expect(moveWorkspaceBot).toHaveBeenCalledWith('sb-1', 'ws-macro'));
      await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull());
    });

    it("shows the server's words when it is working, and stays open", async () => {
      vi.mocked(moveWorkspaceBot).mockRejectedValue(Object.assign(new Error('Request failed with status code 409'), {
        response: { status: 409, data: { detail: { type: 'bot_busy', message: 'Desk Scout is working. Try again when it is done.' } }, headers: {} },
      }));
      renderPage();
      const dialog = await openMove();
      fireEvent.change(within(dialog).getByTestId('move-bot-target'), { target: { value: 'ws-macro' } });
      fireEvent.click(within(dialog).getByRole('button', { name: 'Move' }));
      expect(await within(dialog).findByRole('alert')).toHaveTextContent('Desk Scout is working. Try again when it is done.');
      expect(screen.getByRole('dialog')).toBeInTheDocument();
    });

    it('says there is nowhere to go when no other workspace takes bots', async () => {
      renderPage(shared(), ['ws-desk']);
      const dialog = await openMove();
      expect(dialog).toHaveTextContent("There's no other workspace you can make bots in.");
      expect(within(dialog).queryByTestId('move-bot-target')).toBeNull();
    });
  });

  describe('for someone who may not change it', () => {
    it('reads with every control off, no Move, Delete or Start over, but still opens its calls', async () => {
      renderPage(shared({ can_edit: false }));
      expect(screen.getByTestId('shared-bot-read-only')).toHaveTextContent(
        "Only Desk's managers and its maker can change this bot.",
      );
      expect(screen.getByLabelText('Name')).toBeDisabled();
      expect(screen.getByLabelText('What it does')).toBeDisabled();
      expect(screen.getByRole('button', { name: 'Pick DeepSeek Pro' })).toBeDisabled();
      expect(screen.queryByTestId('workspace-bot-move')).toBeNull();
      expect(screen.queryByRole('button', { name: 'Delete bot' })).toBeNull();
      expect(screen.queryByRole('button', { name: 'Start over' })).toBeNull();
      // Everyone the workspace reaches reads its memory; only editors write it.
      const memory = await memoryField();
      await waitFor(() => expect(memory.value).toBe('# Desk\n- Ana likes short notes.'));
      expect(memory).toHaveAttribute('readonly');
      expect(getWorkspaceBotMemory).toHaveBeenCalled();
      expect(screen.queryByRole('button', { name: 'Clear memory' })).toBeNull();

      const open = screen.getByTestId('shared-bot-open-calls');
      expect(open).toBeEnabled();
      fireEvent.click(open);
      expect(screen.getByTestId('where')).toHaveTextContent('/chat/bots/sb-1/calls');
    });
  });
});
