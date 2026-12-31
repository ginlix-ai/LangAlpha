/**
 * Making a bot in a shared workspace: only someone who may make one there is
 * asked where it lives, the workspace they are in picked for them. A
 * workspace bot needs a written description, has no workspace to hand work
 * to, says what living there means before it is made, and goes through the
 * workspace bots' route, opening its settings once made.
 */
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import '@testing-library/jest-dom';
import { QueryClientProvider } from '@tanstack/react-query';
import { MemoryRouter, Route, Routes, useLocation } from 'react-router';
import { queryKeys } from '@/lib/queryKeys';
import type { SharedWorkspaceEntry } from '@/types/sharedWorkspaces';
import type { WorkspaceBot } from '@/types/workspaceBots';
import { useIsMobile } from '@/hooks/useIsMobile';
import CreateBotDialog from '../CreateBotDialog';
import { botsClient, makeBot } from './fixtures';

vi.mock('@/api/bots', () => ({
  listBots: vi.fn(), listBotThreads: vi.fn(), suggestBot: vi.fn(), createBot: vi.fn(),
  updateBot: vi.fn(), deleteBot: vi.fn(), getBotOptions: vi.fn(),
}));
vi.mock('@/api/workspaceBots', () => ({ listWorkspaceBots: vi.fn(), createWorkspaceBot: vi.fn() }));
vi.mock('@/api/sharedWorkspaces', () => ({ listSharedWorkspaces: vi.fn(() => new Promise(() => {})) }));
vi.mock('../../../utils/api', () => ({
  createWorkspace: vi.fn(),
  getComputers: async () => ({ computers: [], total: 0 }),
  getWorkspaces: async () => ({ workspaces: [] }),
  getWorkspace: async () => undefined,
}));
vi.mock('@/hooks/useAllModels', () => ({
  useAllModels: () => ({ models: {}, slotModels: {}, metadata: {}, payers: {}, isLoading: false, taskCostBaseline: null }),
}));
vi.mock('@/hooks/useTurnModels', () => ({ useTurnDefaultModel: () => null }));
vi.mock('@/hooks/useFavoriteModels', () => ({ useFavoriteModels: () => ({ models: [], add: vi.fn(), remove: vi.fn() }) }));
vi.mock('@/hooks/useProviderCatalog', () => ({ useProviderCatalog: () => ({ entryFor: () => undefined }) }));
vi.mock('@/hooks/useModelProfile', () => ({
  useEffectiveTuning: () => ({ efforts: [], effective: { reasoning_effort: null, speed: null } }),
}));
vi.mock('@/hooks/usePayerLabel', () => ({ usePayerLabel: () => () => '' }));
vi.mock('@/hooks/useIsMobile', () => ({ useIsMobile: vi.fn() }));
vi.mock('@/hooks/useAccount', () => ({
  useAccount: () => ({
    organization: { id: 'org-1', name: 'Acme' }, policy: null, unknown: false, suspended: false,
    organizationName: 'Acme', organizationLabel: 'Acme', teams: [],
    setterName: () => ({ start: '', mid: '' }),
  }),
}));
vi.mock('@/components/botCharacter/BotStudio', () => ({ BotStudio: () => null }));
import { suggestBot, createBot } from '@/api/bots';
import { createWorkspaceBot, listWorkspaceBots } from '@/api/workspaceBots';

const entry = (id: string, name: string) => ({ workspace: { workspace_id: id, name }, shared: {} }) as unknown as SharedWorkspaceEntry;
const RESEARCH = { workspace_id: 'ws-research', name: 'Research' };
const DESK = { workspace_id: 'ws-desk', name: 'Desk' };

function workspaceBot(overrides: Partial<WorkspaceBot> = {}): WorkspaceBot {
  return {
    ...makeBot({ bot_id: 'sb-1', reach: 'workspace' }),
    workspace: DESK,
    can_edit: true,
    llm_model: null,
    reasoning_effort: null,
    ...overrides,
  };
}

function Where() {
  return <div data-testid="where">{useLocation().pathname}</div>;
}

function renderDialog({ on = true, mayMake = [DESK.workspace_id], workspaceId = null as string | null } = {}) {
  const client = botsClient({ bots: [] });
  client.setQueryData(queryKeys.features.list(), {
    features: [{ key: 'bots', enabled: true }, { key: 'shared_workspaces', enabled: true }, { key: 'workspace_bots', enabled: on }],
  });
  client.setQueryData(queryKeys.sharedWorkspaces.list(), {
    workspaces: [entry(RESEARCH.workspace_id, RESEARCH.name), entry(DESK.workspace_id, DESK.name), entry('ws-other', 'Other')],
    can_create: true,
  });
  client.setQueryData(queryKeys.workspaceBots.list(), { bots: [], may_make: { workspace_ids: mayMake } });
  client.setQueryData(queryKeys.bots.options(), {
    profiles: [{ name: 'general', tool_words: [], switches: [] }], default_profile: 'general',
    photo_upload: false, photo_max_bytes: 0, photo_types: [],
  });
  render(
    <QueryClientProvider client={client}>
      <MemoryRouter initialEntries={['/chat']}>
        <CreateBotDialog open onOpenChange={vi.fn()} workspaceId={workspaceId} />
        <Routes><Route path="*" element={<Where />} /></Routes>
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

const picker = () => screen.queryByRole('group', { name: "Who it's for" });

const refusal = (type: string, message: string) => Object.assign(new Error('Request failed with status code 409'), {
  response: { status: 403, data: { detail: { type, message } }, headers: {} },
});

async function describeFor(workspace: string) {
  await userEvent.type(screen.getByLabelText(`What should it do for ${workspace}?`), 'Watch the book');
  await userEvent.click(screen.getByRole('button', { name: 'Continue' }));
}

describe('CreateBotDialog for a workspace bot', () => {
  beforeEach(() => {
    vi.clearAllMocks();
    vi.mocked(useIsMobile).mockReturnValue(false);
    vi.mocked(listWorkspaceBots).mockResolvedValue({ bots: [], may_make: { workspace_ids: [] } });
    vi.mocked(suggestBot).mockResolvedValue({ suggestions: [{ name: 'Desk Scout', handle: 'desk-scout' }], workspace_id: 'ws-1' });
  });

  it('asks no one who may make a bot in no shared workspace where it lives', () => {
    renderDialog({ mayMake: [] });
    expect(picker()).toBeNull();
    expect(screen.getByRole('button', { name: /Not sure yet/ })).toBeInTheDocument();
  });

  it('asks no one while workspace bots are off', () => {
    renderDialog({ on: false });
    expect(picker()).toBeNull();
  });

  it('offers just them and the shared workspaces the server names, in the list\'s order', () => {
    renderDialog({ mayMake: [DESK.workspace_id, RESEARCH.workspace_id] });
    const buttons = Array.from(picker()!.querySelectorAll('button')).map((b) => b.textContent);
    expect(buttons).toEqual(['Just me', 'Research', 'Desk']);
    expect(screen.getByRole('button', { name: 'Just me' })).toHaveAttribute('aria-pressed', 'true');
  });

  it('picks the workspace the person is in, and lets them pick just themselves instead', async () => {
    renderDialog({ mayMake: [DESK.workspace_id, RESEARCH.workspace_id], workspaceId: RESEARCH.workspace_id });
    expect(screen.getByRole('button', { name: 'Research' })).toHaveAttribute('aria-pressed', 'true');
    expect(screen.getByLabelText('What should it do for Research?')).toBeInTheDocument();
    await userEvent.click(screen.getByRole('button', { name: 'Just me' }));
    expect(screen.getByRole('button', { name: 'Just me' })).toHaveAttribute('aria-pressed', 'true');
    expect(screen.getByLabelText('What should it do for you?')).toBeInTheDocument();
  });

  it('picks nothing for them from a workspace they may not make bots in', () => {
    renderDialog({ mayMake: [DESK.workspace_id], workspaceId: RESEARCH.workspace_id });
    expect(screen.getByRole('button', { name: 'Just me' })).toHaveAttribute('aria-pressed', 'true');
  });

  it('makes a workspace bot through its route, after saying what living there means', async () => {
    vi.mocked(createWorkspaceBot).mockResolvedValue(workspaceBot());
    renderDialog();
    await userEvent.click(screen.getByRole('button', { name: 'Desk' }));
    // Its description is the workspace's to write.
    expect(screen.queryByRole('button', { name: /Not sure yet/ })).toBeNull();
    await describeFor('Desk');

    expect(await screen.findByTestId('shared-bot-disclosure')).toHaveTextContent(
      "Everyone in Desk can chat with it on their own and call it in group chats, each on their own credits. It works with the workspace's memory, its answers stay in the chats it was called in, and the workspace's managers can change it.",
    );
    // It runs in its workspace: there is no workspace to hand work to.
    expect(screen.queryByRole('button', { name: /^Where it works/ })).toBeNull();
    expect(screen.queryByText(/Hands deep work/)).toBeNull();

    await userEvent.click(screen.getByRole('button', { name: 'Create bot' }));
    await waitFor(() => expect(createWorkspaceBot).toHaveBeenCalled());
    expect(createWorkspaceBot).toHaveBeenCalledWith(expect.objectContaining({
      workspace_id: DESK.workspace_id,
      name: 'Desk Scout',
      handle: 'desk-scout',
      description: 'Watch the book',
    }));
    const body = vi.mocked(createWorkspaceBot).mock.calls[0][0];
    expect(body).not.toHaveProperty('reach');
    expect(body).not.toHaveProperty('owner');
    expect(createBot).not.toHaveBeenCalled();
    await waitFor(() => expect(screen.getByTestId('where')).toHaveTextContent('/chat/workspace-bots/sb-1'));
  });

  it('says a taken handle at the handle field, a managers-only workspace by name, and another refusal as a whole', async () => {
    vi.mocked(createWorkspaceBot)
      .mockRejectedValueOnce(refusal('handle_taken', 'Desk already has a bot with the handle @desk-scout.'))
      .mockRejectedValueOnce(refusal('bot_makers_managers', 'Only managers make bots here.'))
      .mockRejectedValueOnce(refusal('no_cloud_computer', 'This deployment has no cloud computer a bot can run on.'));
    renderDialog();
    await userEvent.click(screen.getByRole('button', { name: 'Desk' }));
    await describeFor('Desk');
    await userEvent.click(await screen.findByRole('button', { name: 'Create bot' }));
    expect(await screen.findByText('@desk-scout is taken. Try another.')).toBeInTheDocument();

    await userEvent.type(screen.getByLabelText('Handle'), '-2');
    await userEvent.click(screen.getByRole('button', { name: 'Create bot' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('Only managers of Desk can make bots there.');

    await userEvent.click(screen.getByRole('button', { name: 'Create bot' }));
    await waitFor(() => expect(screen.getByRole('alert')).toHaveTextContent('This deployment has no cloud computer a bot can run on.'));
  });

  it('keeps the person\'s own bot as it always was', async () => {
    vi.mocked(createBot).mockResolvedValue(makeBot({ thread_id: 't-new' }));
    renderDialog();
    await userEvent.type(screen.getByLabelText('What should it do for you?'), 'Watch my names');
    await userEvent.click(screen.getByRole('button', { name: 'Continue' }));
    await screen.findByRole('button', { name: /^Where it works/ });
    expect(screen.queryByTestId('shared-bot-disclosure')).toBeNull();
    await userEvent.click(screen.getByRole('button', { name: 'Create bot' }));
    await waitFor(() => expect(createBot).toHaveBeenCalled());
    expect(createWorkspaceBot).not.toHaveBeenCalled();
  });
});
