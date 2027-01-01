/**
 * Creating a bot: the handle follows the name until the person writes one,
 * a taken handle is said at the handle field, suggestions that fail still
 * leave a form to fill, and a made bot opens its conversation. A person not
 * sure what it is for goes on with no description. Where it works and its
 * model are picked in the short view, as the composer picks them; Customize
 * holds the rest, and its summary says what was chosen.
 */
import { describe, expect, it, vi, beforeEach } from 'vitest';
import { act, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import '@testing-library/jest-dom';
import { QueryClientProvider } from '@tanstack/react-query';
import { MemoryRouter, Route, Routes, useLocation } from 'react-router';
import { queryKeys } from '@/lib/queryKeys';
import type { BotOptions } from '@/types/bots';
import { useIsMobile } from '@/hooks/useIsMobile';
import { closeComputersPanel, useComputersHost } from '../../../hooks/computerPanelStore';
import { createWorkspace } from '../../../utils/api';
import CreateBotDialog from '../CreateBotDialog';
import { botsClient, makeBot } from './fixtures';

vi.mock('@/api/bots', () => ({
  listBots: vi.fn(),
  listBotThreads: vi.fn(),
  suggestBot: vi.fn(),
  createBot: vi.fn(),
  updateBot: vi.fn(),
  deleteBot: vi.fn(),
  getBotOptions: vi.fn(),
}));
const WORKSPACES = [
  { workspace_id: 'ws-semis', name: 'Semis coverage' },
  { workspace_id: 'ws-banks', name: 'Banks' },
];
vi.mock('../../../utils/api', () => ({
  createWorkspace: vi.fn(),
  getComputers: async () => ({ computers: [], total: 0 }),
  getWorkspaces: async () => ({ workspaces: WORKSPACES }),
  getWorkspace: async (id: string) => WORKSPACES.find((w) => w.workspace_id === id),
}));
const METADATA: Record<string, { display_name: string; provider: string; reasoning_efforts: string[] }> = {
  'deepseek-flash': { display_name: 'DeepSeek Flash', provider: 'deepseek', reasoning_efforts: ['low', 'high'] },
  'deepseek-pro': { display_name: 'DeepSeek Pro', provider: 'deepseek', reasoning_efforts: ['low', 'high'] },
  'kimi-k3': { display_name: 'Kimi K3', provider: 'moonshot', reasoning_efforts: [] },
};
vi.mock('@/hooks/useAllModels', () => {
  const models = {
    deepseek: { display_name: 'DeepSeek', models: ['deepseek-flash', 'deepseek-pro'] },
    moonshot: { display_name: 'Moonshot', models: ['kimi-k3'] },
  };
  return {
    useAllModels: () => ({
      models, slotModels: models, metadata: METADATA, payers: {}, isLoading: false, taskCostBaseline: null,
    }),
  };
});
vi.mock('@/hooks/useTurnModels', () => ({ useTurnDefaultModel: () => 'deepseek-flash' }));
vi.mock('@/hooks/useFavoriteModels', () => ({ useFavoriteModels: () => ({ models: [], add: vi.fn(), remove: vi.fn() }) }));
vi.mock('@/hooks/useProviderCatalog', () => ({ useProviderCatalog: () => ({ entryFor: () => undefined }) }));
vi.mock('@/hooks/useModelProfile', () => ({
  useEffectiveTuning: (m: string | null) => ({
    efforts: (m && METADATA[m]?.reasoning_efforts) || [],
    effective: { reasoning_effort: 'low', speed: null },
  }),
}));
vi.mock('@/hooks/usePayerLabel', () => ({ usePayerLabel: () => () => '' }));
vi.mock('@/hooks/useIsMobile', () => ({ useIsMobile: vi.fn() }));
vi.mock('@/hooks/useAccount', () => ({
  useAccount: () => ({
    organization: null, policy: null, unknown: false, suspended: false, organizationName: null,
    setterName: () => ({ start: '', mid: '' }),
  }),
}));
vi.mock('@/components/botCharacter/BotStudio', () => ({
  BotStudio: ({ look, onChange }: { look: { kind: string }; onChange: (look: unknown) => void }) => (
    <button type="button" onClick={() => onChange({ ...look, hue: 'rose' })}>Make it rose</button>
  ),
}));
import { createBot, getBotOptions, suggestBot } from '@/api/bots';
const mockSuggest = vi.mocked(suggestBot);
const mockCreate = vi.mocked(createBot);

function Where() {
  useComputersHost(false);
  return <div data-testid="where">{useLocation().pathname}</div>;
}

const OPTIONS: BotOptions = {
  profiles: [
    { name: 'general', tool_words: ['web', 'code', 'shell'], switches: ['connectors'] },
    { name: 'area', tool_words: ['web', 'code', 'shell', 'area_data'], switches: ['connectors'] },
  ],
  default_profile: 'area',
  photo_upload: false,
  photo_max_bytes: 5 * 1024 * 1024,
  photo_types: ['image/png'],
};

/** `options: null` leaves the options to be read from the server. */
function renderDialog({ options }: { options?: BotOptions | null } = {}) {
  const onOpenChange = vi.fn();
  const client = botsClient({ bots: [] });
  if (options !== null) client.setQueryData(queryKeys.bots.options(), options ?? { ...OPTIONS, profiles: [OPTIONS.profiles[0]], default_profile: 'general' });
  for (const ws of WORKSPACES) client.setQueryData(queryKeys.workspaces.detail(ws.workspace_id), ws);
  render(
    <QueryClientProvider client={client}>
      <MemoryRouter initialEntries={['/chat']}>
        <CreateBotDialog open onOpenChange={onOpenChange} />
        <Routes><Route path="*" element={<Where />} /></Routes>
      </MemoryRouter>
    </QueryClientProvider>,
  );
  return { onOpenChange };
}

async function describeIt(text = 'Watch the chip names I follow') {
  await userEvent.type(screen.getByLabelText('What should it do for you?'), text);
  await userEvent.click(screen.getByRole('button', { name: 'Continue' }));
}

async function openNewWorkspace() {
  const where = screen.getByRole('button', { name: /^Where it works/ });
  await userEvent.click(where);
  await userEvent.click(screen.getByRole('button', { name: 'New workspace' }));
  return { where, name: await screen.findByRole('textbox', { name: /Workspace Name/ }) };
}

const modelRow = (model: string) => screen.getAllByRole('row').find((r) => r.dataset.key === model)!;
/** A model on its brand's tab; the first tab holds the favorites and the default. */
async function pickModel(brand: string, model: string) {
  await userEvent.click(within(screen.getByRole('radiogroup', { name: 'Model groups' })).getByRole('radio', { name: brand }));
  await userEvent.click(modelRow(model));
}
/** A level in the picker's tuning pane; the trigger shows the same words. */
function level(label: string) {
  const found = within(screen.getByRole('menu', { name: 'Reasoning' }))
    .getAllByRole('menuitemradio').find((el) => within(el).queryByText(label));
  if (!found) throw new Error(`no level labelled ${label}`);
  return found;
}

/** The look the dialog showed, which create stores. */
const LOOK = expect.objectContaining({ kind: 'character' });

const nameField = () => screen.getByLabelText('Name') as HTMLInputElement;
const handleField = () => screen.getByLabelText('Handle') as HTMLInputElement;

describe('CreateBotDialog', () => {
  beforeEach(() => {
    vi.clearAllMocks();
    vi.mocked(useIsMobile).mockReturnValue(false);
    mockSuggest.mockResolvedValue({
      suggestions: [
        { name: 'Scout', handle: 'semis-scout' },
        { name: 'Ledger', handle: 'ledger' },
        { name: 'Tape', handle: 'tape' },
      ],
      workspace_id: 'ws-semis',
    });
  });

  it('fills the first suggestion and says where deep work will go', async () => {
    renderDialog();
    await describeIt();
    expect(mockSuggest).toHaveBeenCalledWith('Watch the chip names I follow');
    expect(nameField().value).toBe('Scout');
    expect(handleField().value).toBe('semis-scout');
    expect(screen.getByRole('button', { name: /Ledger/ })).toHaveAttribute('aria-pressed', 'false');
    expect(screen.getByText('Hands deep work to a thread in Semis coverage')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: /^Where it works/ })).toHaveTextContent('All workspaces');
    expect(screen.getByText('Answers in short messages')).toBeInTheDocument();
  });

  it('lets the handle follow the name until the person writes one', async () => {
    renderDialog();
    await describeIt();
    await userEvent.clear(nameField());
    await userEvent.type(nameField(), 'Morning Brief');
    expect(handleField().value).toBe('morning-brief');

    // Picking a suggestion takes its own handle.
    await userEvent.click(screen.getByRole('button', { name: /Ledger/ }));
    expect(handleField().value).toBe('ledger');

    await userEvent.clear(handleField());
    await userEvent.type(handleField(), 'my-desk');
    await userEvent.type(nameField(), ' two');
    expect(handleField().value).toBe('my-desk');

    // Cleared and left empty, it follows the name again.
    await userEvent.clear(handleField());
    await userEvent.tab();
    expect(handleField().value).toBe('ledger-two');
  });

  it('still gives a form to fill when suggestions fail', async () => {
    mockSuggest.mockRejectedValueOnce(new Error('down'));
    renderDialog();
    await describeIt();
    expect(nameField().value).toBe('');
    expect(handleField().value).toBe('');
    expect(screen.queryByRole('alert')).toBeNull();
    expect(screen.getByText('Hands deep work to a thread in one of your workspaces')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Create bot' })).toBeDisabled();
    await userEvent.type(nameField(), 'Tape');
    expect(handleField().value).toBe('tape');
    expect(screen.getByRole('button', { name: 'Create bot' })).toBeEnabled();
  });

  it('says a taken handle at the handle field and keeps the dialog open', async () => {
    mockCreate.mockRejectedValueOnce(Object.assign(new Error('Request failed with status code 409'), {
      response: { status: 409, data: { detail: 'Handle taken' }, headers: {} },
    }));
    const { onOpenChange } = renderDialog();
    await describeIt();
    await userEvent.click(screen.getByRole('button', { name: 'Create bot' }));
    await waitFor(() => expect(screen.getByText('@semis-scout is taken. Try another.')).toBeInTheDocument());
    expect(handleField()).toHaveAttribute('aria-invalid', 'true');
    expect(handleField()).toHaveFocus();
    expect(onOpenChange).not.toHaveBeenCalledWith(false);

    // Typing a new handle clears it.
    await userEvent.type(handleField(), '-2');
    expect(screen.queryByText('@semis-scout is taken. Try another.')).toBeNull();
  });

  it("closes and opens the new bot's conversation", async () => {
    mockCreate.mockResolvedValueOnce(makeBot({ thread_id: 't-new' }));
    const { onOpenChange } = renderDialog();
    await describeIt();
    await userEvent.click(screen.getByRole('button', { name: 'Create bot' }));
    await waitFor(() => expect(onOpenChange).toHaveBeenCalledWith(false));
    expect(mockCreate).toHaveBeenCalledWith({
      description: 'Watch the chip names I follow', name: 'Scout', handle: 'semis-scout', workspace_id: 'ws-semis',
      settings: { avatar: LOOK },
    });
    expect(screen.getByTestId('where')).toHaveTextContent('/chat/t/t-new');
  });

  it('goes on with no description when the person is not sure yet', async () => {
    mockSuggest.mockResolvedValueOnce({ suggestions: [{ name: 'Remy', handle: 'remy' }], workspace_id: null });
    mockCreate.mockResolvedValueOnce(makeBot({ thread_id: 't-new', description: '' }));
    renderDialog();
    await userEvent.click(screen.getByRole('button', { name: /Not sure yet/ }));
    expect(mockSuggest).toHaveBeenCalledWith(null);
    expect(screen.getByText('No description yet. It writes one after your first few messages.')).toBeInTheDocument();
    await userEvent.click(screen.getByRole('button', { name: 'Create bot' }));
    await waitFor(() => expect(mockCreate).toHaveBeenCalledWith({
      name: 'Remy', handle: 'remy', settings: { keeps_description: true, avatar: LOOK },
    }));
  });

  it('creates and selects a workspace without submitting or leaving the bot draft', async () => {
    // The refreshed list still has only the old rows.
    vi.mocked(createWorkspace).mockResolvedValueOnce({ workspace_id: 'ws-new', name: 'Energy', is_home: false });
    mockCreate.mockResolvedValueOnce(makeBot({ workspace_id: 'ws-new', reach: 'workspace' }));
    const { onOpenChange } = renderDialog();
    await describeIt();
    await userEvent.click(screen.getByRole('button', { name: /Ledger/ }));
    const { where, name } = await openNewWorkspace();
    expect(screen.getByRole('button', { name: 'Create and select' })).toBeDisabled();
    await userEvent.type(name, ' Energy {Enter}');

    await waitFor(() => expect(where).toHaveTextContent('Energy'));
    expect(createWorkspace).toHaveBeenCalledWith('Energy', '', {}, undefined);
    expect(mockCreate).not.toHaveBeenCalled();
    expect(onOpenChange).not.toHaveBeenCalled();
    expect(screen.getByTestId('where')).toHaveTextContent(/^\/chat$/);
    await userEvent.click(where);
    expect(screen.getByRole('menuitemradio', { name: 'Energy' })).toBeChecked();
    await userEvent.keyboard('{Escape}');

    await userEvent.click(screen.getByRole('button', { name: 'Create bot' }));
    await waitFor(() => expect(mockCreate).toHaveBeenCalledWith({
      description: 'Watch the chip names I follow', name: 'Ledger', handle: 'ledger',
      reach: 'workspace', workspace_id: 'ws-new', settings: { avatar: LOOK },
    }));
  });

  it('keeps a refused workspace name editable and restores the old selection on Escape', async () => {
    vi.mocked(createWorkspace).mockRejectedValueOnce({
      response: { status: 409, data: { detail: { code: 'workspace_name_taken', name: 'Banks' } } },
    });
    const { onOpenChange } = renderDialog();
    await describeIt();
    await userEvent.click(screen.getByRole('button', { name: /^Where it works/ }));
    await userEvent.click(screen.getByRole('menuitemradio', { name: 'Banks' }));
    const { where, name } = await openNewWorkspace();
    await userEvent.type(name, 'Banks');
    await userEvent.click(screen.getByRole('button', { name: 'Create and select' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('already exists');
    expect(name).toHaveValue('Banks');
    await userEvent.keyboard('{Escape}');
    await waitFor(() => expect(where).toHaveFocus());
    expect(where).toHaveTextContent('Banks');
    expect(mockCreate).not.toHaveBeenCalled();
    expect(onOpenChange).not.toHaveBeenCalled();
  });

  it.each(['handle', 'content'])('requires a fresh swipe after a workspace refusal during a drag on the %s', async (target) => {
    vi.mocked(useIsMobile).mockReturnValue(true);
    let refuse!: () => void;
    vi.mocked(createWorkspace).mockReturnValueOnce(new Promise((_, reject) => {
      refuse = () => reject({
        response: { status: 409, data: { detail: { code: 'workspace_name_taken', name: 'Energy' } } },
      });
    }));
    renderDialog();
    await describeIt();
    const { name } = await openNewWorkspace();
    const sheet = screen.getByRole('dialog', { name: 'New workspace' });
    const handle = sheet.querySelector('[data-slot="sheet-handle"]')!;
    const touch = (clientY: number) => {
      const touches = [{ clientX: 50, clientY }];
      return { touches, changedTouches: touches };
    };
    const drag = (distance: number) => {
      fireEvent.touchStart(handle, touch(100));
      fireEvent.touchMove(handle, touch(100 + distance));
    };
    await userEvent.type(name, 'Energy');
    await waitFor(() => {
      drag(60);
      expect(sheet.style.translate).toBe('0 60px');
    });
    await userEvent.keyboard('{Enter}');
    expect(name).toHaveAttribute('readonly');
    expect(sheet.style.translate).toBeFalsy();
    fireEvent.touchEnd(handle);
    const held = target === 'handle' ? handle : name;
    fireEvent.touchStart(held, touch(350));
    fireEvent.touchMove(held, touch(600));
    expect(sheet.style.translate).toBeFalsy();
    // Flush the new swipe listeners before continuing the same touch.
    await act(async () => refuse());
    expect(screen.getByRole('alert')).toBeInTheDocument();
    expect(name).not.toHaveAttribute('readonly');
    fireEvent.touchMove(held, touch(601));
    if (target === 'content') fireEvent.touchMove(held, touch(750));
    fireEvent.touchEnd(held);
    expect(sheet).toBeInTheDocument();
    expect(sheet.style.translate).toBeFalsy();
    drag(250);
    fireEvent.touchEnd(handle);
    expect(sheet).not.toBeInTheDocument();
    expect(mockCreate).not.toHaveBeenCalled();
  });

  it('steps aside for computer setup and returns to the same bot', async () => {
    vi.mocked(createWorkspace).mockRejectedValueOnce({
      response: { status: 409, data: { detail: { code: 'needs_computer' } } },
    });
    renderDialog();
    await describeIt();
    await userEvent.click(screen.getByRole('button', { name: /Ledger/ }));
    const { name } = await openNewWorkspace();
    await userEvent.type(name, 'Energy{Enter}');
    try {
      await userEvent.click(await screen.findByRole('button', { name: 'Add a computer' }));
      expect(screen.queryByRole('dialog')).toBeNull();
    } finally {
      act(() => closeComputersPanel());
    }
    expect(nameField()).toHaveValue('Ledger');
    expect(mockCreate).not.toHaveBeenCalled();
  });

  it('picks where it works and its model in the short view, as the composer does', async () => {
    mockCreate.mockResolvedValueOnce(makeBot({ thread_id: 't-new' }));
    renderDialog();
    await describeIt();

    await userEvent.click(screen.getByRole('button', { name: /^Where it works/ }));
    await userEvent.click(screen.getByRole('menuitemradio', { name: 'Banks' }));
    expect(screen.getByRole('button', { name: /^Where it works/ })).toHaveTextContent('Banks');

    // The person's default is marked in the list, and is what the trigger names.
    await userEvent.click(screen.getByRole('button', { name: /^Model/ }));
    const flash = modelRow('deepseek-flash');
    expect(within(flash).getByText('Your default')).toBeInTheDocument();
    await pickModel('DeepSeek', 'deepseek-pro');
    await userEvent.click(level('High'));
    await userEvent.keyboard('{Escape}');
    expect(screen.getByRole('dialog', { name: 'New bot' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: /^Model/ })).toHaveTextContent('High');

    // A bot in one workspace has no thread elsewhere to hand work to.
    await userEvent.click(screen.getByRole('button', { name: 'Customize' }));
    expect(screen.queryByLabelText('Work style')).toBeNull();
    expect(screen.queryByLabelText('Hands work to')).toBeNull();
    await userEvent.click(screen.getByRole('button', { name: 'Done' }));

    await userEvent.click(screen.getByRole('button', { name: 'Create bot' }));
    await waitFor(() => expect(mockCreate).toHaveBeenCalledWith({
      description: 'Watch the chip names I follow',
      name: 'Scout',
      handle: 'semis-scout',
      reach: 'workspace',
      workspace_id: 'ws-banks',
      settings: { avatar: LOOK },
      model: 'deepseek-pro',
      effort: 'high',
    }));
  });

  it("keeps the person's pick of where it hands work through a new description", async () => {
    mockCreate.mockResolvedValueOnce(makeBot());
    renderDialog();
    await describeIt();
    await userEvent.click(screen.getByRole('button', { name: 'Customize' }));
    await userEvent.selectOptions(screen.getByLabelText('Hands work to'), 'ws-banks');
    await userEvent.click(screen.getByRole('button', { name: 'Done' }));
    await userEvent.click(screen.getByRole('button', { name: 'Edit' }));
    await describeIt(' every day');
    expect(mockSuggest).toHaveBeenCalledTimes(2);
    expect(screen.getByText('Hands deep work to a thread in Banks')).toBeInTheDocument();
    await userEvent.click(screen.getByRole('button', { name: 'Create bot' }));
    await waitFor(() => expect(mockCreate).toHaveBeenCalledWith(expect.objectContaining({ workspace_id: 'ws-banks' })));
  });

  it('follows the new suggestion after a pick that Customize canceled', async () => {
    renderDialog();
    await describeIt();
    await userEvent.click(screen.getByRole('button', { name: 'Customize' }));
    await userEvent.selectOptions(screen.getByLabelText('Hands work to'), '');
    await userEvent.click(screen.getByRole('button', { name: 'Cancel' }));
    mockSuggest.mockResolvedValueOnce({ suggestions: [{ name: 'Vault', handle: 'vault' }], workspace_id: 'ws-banks' });
    await userEvent.click(screen.getByRole('button', { name: 'Edit' }));
    await describeIt(' and banks');
    expect(screen.getByText('Hands deep work to a thread in Banks')).toBeInTheDocument();
  });

  it('closes only the picker on Escape, and gives focus back to its trigger', async () => {
    renderDialog();
    await describeIt();
    const trigger = screen.getByRole('button', { name: /^Model/ });
    trigger.focus();
    await userEvent.keyboard('{Enter}');
    expect(trigger).toHaveAttribute('aria-expanded', 'true');
    await waitFor(() => expect(document.activeElement?.closest('[data-composer-panel]')).not.toBeNull());

    await userEvent.keyboard('{Escape}');
    expect(screen.getByRole('dialog', { name: 'New bot' })).toBeInTheDocument();
    expect(trigger).toHaveAttribute('aria-expanded', 'false');
    await waitFor(() => expect(document.querySelector('[data-composer-panel]')).toBeNull());
    await waitFor(() => expect(trigger).toHaveFocus());
  });

  it('follows the default again when the default is picked, and drops an effort a model lacks', async () => {
    mockCreate.mockResolvedValueOnce(makeBot({ thread_id: 't-new' }));
    renderDialog();
    await describeIt();
    await userEvent.click(screen.getByRole('button', { name: /^Model/ }));
    await pickModel('DeepSeek', 'deepseek-pro');
    await userEvent.click(level('High'));
    // Kimi offers no level, so the picker closes on it and High goes.
    await pickModel('Moonshot', 'kimi-k3');
    await userEvent.click(screen.getByRole('button', { name: /^Model/ }));
    await userEvent.click(modelRow('deepseek-flash'));
    await userEvent.keyboard('{Escape}');
    await userEvent.click(screen.getByRole('button', { name: 'Create bot' }));
    await waitFor(() => expect(mockCreate).toHaveBeenCalledWith({
      description: 'Watch the chip names I follow', name: 'Scout', handle: 'semis-scout', workspace_id: 'ws-semis',
      settings: { avatar: LOOK },
    }));
  });

  it("says a model the server can't run under the model control", async () => {
    mockCreate.mockRejectedValueOnce(Object.assign(new Error('Request failed with status code 400'), {
      response: {
        status: 400,
        data: { detail: { type: 'model_unavailable', message: "Model 'deepseek-pro' is not available. Pick one from the model list." } },
        headers: {},
      },
    }));
    renderDialog();
    await describeIt();
    await userEvent.click(screen.getByRole('button', { name: /^Model/ }));
    await pickModel('Moonshot', 'kimi-k3');
    await userEvent.click(screen.getByRole('button', { name: 'Create bot' }));
    expect(await screen.findByRole('alert')).toHaveTextContent("Model 'deepseek-pro' is not available.");
    expect(screen.getByRole('button', { name: /^Model/ })).toHaveAttribute('aria-invalid', 'true');
    await userEvent.click(screen.getByRole('button', { name: /^Model/ }));
    await userEvent.click(modelRow('deepseek-flash'));
    expect(screen.queryByRole('alert')).toBeNull();
  });

  describe('other names', () => {
    const OTHERS = {
      suggestions: [
        { name: 'Wren', handle: 'wren' },
        { name: 'Deal Tracker', handle: 'deal-tracker' },
        { name: 'Atlas', handle: 'atlas' },
      ],
      workspace_id: 'ws-banks',
    };
    const chipNames = () => within(screen.getByRole('group', { name: 'Pick a name' }))
      .getAllByRole('button').map((b) => b.textContent);
    const openOptions = () => userEvent.click(screen.getByRole('button', { name: 'Choose a style or add a note' }));

    it('asks for names unlike those shown, keeps the old ones while it waits, and leaves the fields alone', async () => {
      renderDialog();
      await describeIt();
      let answer!: (value: typeof OTHERS) => void;
      mockSuggest.mockReturnValueOnce(new Promise((resolve) => { answer = resolve; }));
      await userEvent.click(screen.getByRole('button', { name: 'New names' }));

      expect(mockSuggest).toHaveBeenLastCalledWith('Watch the chip names I follow', {
        note: '', style: null, avoid: ['Scout', 'Ledger', 'Tape'],
      });
      expect(screen.getByRole('group', { name: 'Pick a name' })).toHaveAttribute('aria-busy', 'true');
      expect(chipNames().join()).toMatch(/Scout.*Ledger.*Tape/);

      answer(OTHERS);
      await waitFor(() => expect(chipNames().join()).toMatch(/Wren.*Deal Tracker.*Atlas/));
      expect(nameField().value).toBe('Scout');
      expect(handleField().value).toBe('semis-scout');
      // Where deep work goes was settled by the first names.
      expect(screen.getByText('Hands deep work to a thread in Semis coverage')).toBeInTheDocument();

      // The next ask keeps out every name shown so far.
      mockSuggest.mockResolvedValueOnce(OTHERS);
      await userEvent.click(screen.getByRole('button', { name: 'New names' }));
      expect(mockSuggest).toHaveBeenLastCalledWith('Watch the chip names I follow', {
        note: '', style: null, avoid: ['Scout', 'Ledger', 'Tape', 'Wren', 'Deal Tracker', 'Atlas'],
      });
    });

    it('lays every answer out one name to a row, so long names and short take the same height', async () => {
      renderDialog();
      await describeIt();
      const rows = () => within(screen.getByRole('group', { name: 'Pick a name' })).getAllByRole('button');
      const oneToARow = () => {
        const group = screen.getByRole('group', { name: 'Pick a name' });
        // A column of full-width rows: nothing wraps, so the row count is the names'.
        expect(group).toHaveClass('flex-col');
        expect(group).not.toHaveClass('flex-wrap');
        for (const row of rows()) expect(row).toHaveClass('w-full');
      };
      oneToARow();
      mockSuggest.mockResolvedValueOnce(OTHERS);
      await userEvent.click(screen.getByRole('button', { name: 'New names' }));
      await waitFor(() => expect(chipNames().join()).toMatch(/Wren.*Deal Tracker.*Atlas/));
      oneToARow();
      expect(rows()).toHaveLength(3);
    });

    it('keeps the old names and says so quietly when the ask fails', async () => {
      renderDialog();
      await describeIt();
      mockSuggest.mockRejectedValueOnce(new Error('down'));
      await userEvent.click(screen.getByRole('button', { name: 'New names' }));
      expect(await screen.findByText("Couldn't get new names. Try again.")).toBeInTheDocument();
      expect(chipNames().join()).toMatch(/Scout.*Ledger.*Tape/);
      expect(screen.queryByRole('alert')).toBeNull();
    });

    it('says when a fixed list has run out', async () => {
      mockSuggest.mockResolvedValueOnce({ suggestions: [{ name: 'Remy', handle: 'remy' }], workspace_id: null });
      renderDialog();
      await userEvent.click(screen.getByRole('button', { name: /Not sure yet/ }));
      mockSuggest.mockResolvedValueOnce({ suggestions: [], workspace_id: null });
      await userEvent.click(screen.getByRole('button', { name: 'New names' }));
      expect(mockSuggest).toHaveBeenLastCalledWith(null, { note: '', style: null, avoid: ['Remy'] });
      expect(await screen.findByText("You've seen every name on this list. Try a style or a note.")).toBeInTheDocument();
    });

    it('asks at once for a style, keeps it for later asks, and clears it on a second tap', async () => {
      renderDialog();
      await describeIt();
      await openOptions();
      mockSuggest.mockResolvedValue(OTHERS);
      await userEvent.click(screen.getByRole('button', { name: 'Role' }));
      expect(mockSuggest).toHaveBeenLastCalledWith('Watch the chip names I follow', expect.objectContaining({ style: 'role' }));
      expect(screen.getByRole('button', { name: 'Role' })).toHaveAttribute('aria-pressed', 'true');

      await userEvent.click(screen.getByRole('button', { name: 'New names' }));
      expect(mockSuggest).toHaveBeenLastCalledWith('Watch the chip names I follow', expect.objectContaining({ style: 'role' }));

      const asks = mockSuggest.mock.calls.length;
      await userEvent.click(screen.getByRole('button', { name: 'Role' }));
      expect(screen.getByRole('button', { name: 'Role' })).toHaveAttribute('aria-pressed', 'false');
      expect(mockSuggest).toHaveBeenCalledTimes(asks);
    });

    it('sends the note with Enter, with the style, and never creates the bot from it', async () => {
      renderDialog();
      await describeIt();
      await openOptions();
      // Opening the panel puts the person in the note.
      const note = screen.getByLabelText('What you want in a name');
      expect(note).toHaveFocus();
      mockSuggest.mockResolvedValue(OTHERS);
      await userEvent.click(screen.getByRole('button', { name: 'Mythic' }));
      await userEvent.type(note, 'Norse only{Enter}');
      expect(mockSuggest).toHaveBeenLastCalledWith('Watch the chip names I follow', expect.objectContaining({
        note: 'Norse only', style: 'mythic',
      }));
      expect(mockCreate).not.toHaveBeenCalled();

      // Escape shuts the panel, not the dialog, and its note is not sent.
      await userEvent.type(note, '{Escape}');
      expect(screen.getByRole('dialog', { name: 'New bot' })).toBeInTheDocument();
      expect(screen.getByRole('button', { name: 'Choose a style or add a note' })).toHaveAttribute('aria-expanded', 'false');
      await userEvent.click(screen.getByRole('button', { name: 'New names' }));
      expect(mockSuggest).toHaveBeenLastCalledWith('Watch the chip names I follow', expect.objectContaining({ note: '' }));
    });

    it('drops a late answer: an older ask never ends a newer one or puts its names over them', async () => {
      renderDialog();
      await describeIt();
      await openOptions();
      const group = () => screen.getByRole('group', { name: 'Pick a name' });
      let older!: (value: typeof OTHERS) => void;
      let newer!: (value: typeof OTHERS) => void;
      mockSuggest.mockReturnValueOnce(new Promise((resolve) => { older = resolve; }));
      await userEvent.click(screen.getByRole('button', { name: 'New names' }));
      // A style asks again at once, while the first ask is still out.
      mockSuggest.mockReturnValueOnce(new Promise((resolve) => { newer = resolve; }));
      await userEvent.click(screen.getByRole('button', { name: 'Role' }));
      expect(group()).toHaveAttribute('aria-busy', 'true');

      older({ suggestions: [{ name: 'Stale', handle: 'stale' }, { name: 'Old', handle: 'old' }, { name: 'Late', handle: 'late' }], workspace_id: 'ws-banks' });
      await new Promise((resolve) => setTimeout(resolve, 0));
      expect(group()).toHaveAttribute('aria-busy', 'true');
      expect(chipNames().join()).toMatch(/Scout.*Ledger.*Tape/);

      newer(OTHERS);
      await waitFor(() => expect(group()).toHaveAttribute('aria-busy', 'false'));
      expect(chipNames().join()).toMatch(/Wren.*Deal Tracker.*Atlas/);
      expect(chipNames().join()).not.toMatch(/Stale/);
    });

    it('gives a long typed name a handle cut at a word', async () => {
      renderDialog();
      await describeIt();
      await userEvent.clear(nameField());
      await userEvent.type(nameField(), 'Quarterly Earnings Analyst');
      expect(handleField().value).toBe('quarterly-earnings');
    });
  });

  describe('presets', () => {
    const box = () => screen.getByLabelText('What should it do for you?') as HTMLTextAreaElement;

    it("offers the base's starting points and one per other profile, with no profile they have none", async () => {
      renderDialog({ options: OPTIONS });
      const group = screen.getByRole('group', { name: 'Start from' });
      expect(within(group).getAllByRole('button').map((b) => b.textContent)).toEqual([
        'General assistant', 'Writing partner', 'Researcher', 'Area',
      ]);
    });

    it('only fills the fields: the description, profile, tone and the look', async () => {
      mockCreate.mockResolvedValueOnce(makeBot({ thread_id: 't-new' }));
      renderDialog({ options: OPTIONS });
      await userEvent.click(screen.getByRole('button', { name: 'Researcher' }));
      expect(screen.getByRole('button', { name: 'Researcher' })).toHaveAttribute('aria-pressed', 'true');
      expect(box().value).toMatch(/^Research questions in depth/);
      await userEvent.click(screen.getByRole('button', { name: 'Continue' }));
      expect(screen.getByText('Built from the General profile')).toBeInTheDocument();
      expect(screen.getByText('Replies in a formal tone')).toBeInTheDocument();
      await userEvent.click(screen.getByRole('button', { name: 'Create bot' }));
      await waitFor(() => expect(mockCreate).toHaveBeenCalled());
      expect(mockCreate.mock.calls[0][0].settings).toEqual({
        avatar: expect.objectContaining({ kind: 'character', accessory: 'glasses' }),
        profile: 'general',
        tone: 'formal',
      });
    });

    it("narrows the writer's tools", async () => {
      mockCreate.mockResolvedValueOnce(makeBot({ thread_id: 't-new' }));
      renderDialog({ options: OPTIONS });
      await userEvent.click(screen.getByRole('button', { name: 'Writing partner' }));
      await userEvent.click(screen.getByRole('button', { name: 'Continue' }));
      expect(screen.getByText('Uses only Web search and fetch')).toBeInTheDocument();
      await userEvent.click(screen.getByRole('button', { name: 'Create bot' }));
      await waitFor(() => expect(mockCreate).toHaveBeenCalled());
      expect(mockCreate.mock.calls[0][0].settings).toEqual({
        avatar: expect.objectContaining({ accessory: 'sprout' }), profile: 'general', tone: 'warm', tools: { words_off: ['code', 'shell'] },
      });
    });

    it("replaces an earlier preset's fields, and the default profile saves none", async () => {
      mockCreate.mockResolvedValueOnce(makeBot({ thread_id: 't-new' }));
      renderDialog({ options: OPTIONS });
      await userEvent.click(screen.getByRole('button', { name: 'Writing partner' }));
      await userEvent.click(screen.getByRole('button', { name: 'Area' }));
      expect(box().value).toBe('');
      await userEvent.type(box(), 'Track my area');
      await userEvent.click(screen.getByRole('button', { name: 'Continue' }));
      await userEvent.click(screen.getByRole('button', { name: 'Create bot' }));
      await waitFor(() => expect(mockCreate).toHaveBeenCalled());
      expect(mockCreate.mock.calls[0][0].settings).toEqual({ avatar: LOOK });
    });

    it('fills a preset picked before the options come once they do, and never guesses the default', async () => {
      mockCreate.mockResolvedValueOnce(makeBot({ thread_id: 't-new' }));
      let answer!: (options: BotOptions) => void;
      vi.mocked(getBotOptions).mockReturnValueOnce(new Promise((r) => { answer = r; }));
      renderDialog({ options: null });
      await userEvent.click(screen.getByRole('button', { name: 'Writing partner' }));
      await act(async () => { answer(OPTIONS); });
      await userEvent.click(screen.getByRole('button', { name: 'Continue' }));
      await userEvent.click(screen.getByRole('button', { name: 'Create bot' }));
      await waitFor(() => expect(mockCreate).toHaveBeenCalled());
      expect(mockCreate.mock.calls[0][0].settings).toMatchObject({
        profile: 'general', tone: 'warm', tools: { words_off: ['code', 'shell'] },
      });
    });

    it('holds the dialog busy while Create waits on the options for a preset', async () => {
      mockCreate.mockResolvedValueOnce(makeBot({ thread_id: 't-new' }));
      let answer!: (options: BotOptions) => void;
      vi.mocked(getBotOptions)
        .mockRejectedValueOnce(new Error('down'))
        .mockReturnValueOnce(new Promise((r) => { answer = r; }));
      renderDialog({ options: null });
      await userEvent.click(screen.getByRole('button', { name: 'Writing partner' }));
      await userEvent.click(screen.getByRole('button', { name: 'Continue' }));
      await userEvent.click(screen.getByRole('button', { name: 'Create bot' }));
      await waitFor(() => expect(screen.getByRole('button', { name: /Creating/ })).toBeDisabled());
      expect(mockCreate).not.toHaveBeenCalled();
      expect(screen.getByRole('button', { name: 'Customize' })).toBeDisabled();
      await act(async () => { answer(OPTIONS); });
      await waitFor(() => expect(mockCreate).toHaveBeenCalledTimes(1));
    });

    it("keeps a waiting preset's profile and tools through a Customize Cancel", async () => {
      mockCreate.mockResolvedValueOnce(makeBot({ thread_id: 't-new' }));
      let answer!: (options: BotOptions) => void;
      vi.mocked(getBotOptions).mockReturnValueOnce(new Promise((r) => { answer = r; }));
      renderDialog({ options: null });
      await userEvent.click(screen.getByRole('button', { name: 'Writing partner' }));
      await userEvent.click(screen.getByRole('button', { name: 'Continue' }));
      await userEvent.click(screen.getByRole('button', { name: 'Customize' }));
      // The options come while Customize is open, then the person cancels it.
      await act(async () => { answer(OPTIONS); });
      await userEvent.click(screen.getByRole('button', { name: 'Cancel' }));
      await userEvent.click(screen.getByRole('button', { name: 'Create bot' }));
      await waitFor(() => expect(mockCreate).toHaveBeenCalled());
      expect(mockCreate.mock.calls[0][0].settings).toMatchObject({
        profile: 'general', tone: 'warm', tools: { words_off: ['code', 'shell'] },
      });
    });

    it('asks for the options again on Create where they never came, and says so', async () => {
      vi.mocked(getBotOptions).mockRejectedValue(Object.assign(new Error('nope'), { response: { status: 400, data: {} } }));
      renderDialog({ options: null });
      await userEvent.click(screen.getByRole('button', { name: 'Writing partner' }));
      await userEvent.click(screen.getByRole('button', { name: 'Continue' }));
      await userEvent.click(screen.getByRole('button', { name: 'Create bot' }));
      expect(await screen.findByText("Couldn't load what this bot can be set to. Try again.")).toBeInTheDocument();
      expect(mockCreate).not.toHaveBeenCalled();
    });

    it("keeps the person's own words", async () => {
      renderDialog({ options: OPTIONS });
      await userEvent.type(box(), 'My own words');
      await userEvent.click(screen.getByRole('button', { name: 'General assistant' }));
      expect(box().value).toBe('My own words');
    });
  });

  it('opens the look and Customize as pages of their own, and Cancel puts back what they opened on', async () => {
    renderDialog();
    await describeIt();
    await userEvent.click(screen.getByRole('button', { name: 'Change look' }));
    // The page replaces the form rather than growing under it.
    expect(screen.queryByRole('button', { name: 'Create bot' })).toBeNull();
    await userEvent.click(screen.getByRole('button', { name: 'Make it rose' }));
    await userEvent.click(screen.getByRole('button', { name: 'Cancel' }));
    expect(screen.getByRole('button', { name: 'Create bot' })).toBeInTheDocument();

    await userEvent.click(screen.getByRole('button', { name: 'Customize' }));
    expect(screen.queryByRole('button', { name: 'Create bot' })).toBeNull();
    await userEvent.selectOptions(screen.getByLabelText('Tone'), 'warm');
    await userEvent.click(screen.getByRole('button', { name: 'Cancel' }));
    expect(screen.queryByText(/warm tone/i)).toBeNull();
    expect(screen.getByRole('button', { name: 'Customize' })).toHaveFocus();
  });

  it('gives focus back to the page button only on the way back from its page', async () => {
    renderDialog();
    await describeIt();
    await userEvent.click(screen.getByRole('button', { name: 'Change look' }));
    await userEvent.click(screen.getByRole('button', { name: 'Done' }));
    expect(screen.getByRole('button', { name: 'Change look' })).toHaveFocus();
    // Out to the description and on again: the first name, as at first.
    await userEvent.click(screen.getByRole('button', { name: 'Edit' }));
    await userEvent.click(screen.getByRole('button', { name: 'Continue' }));
    expect(screen.getByRole('button', { name: /Scout/ })).toHaveFocus();
  });

  it('takes Escape on the look or Customize page for its Cancel, keeping the draft', async () => {
    const { onOpenChange } = renderDialog();
    await describeIt();
    // Ledger's own look is moss.
    await userEvent.click(screen.getByRole('button', { name: /Ledger/ }));
    await userEvent.click(screen.getByRole('button', { name: 'Change look' }));
    await userEvent.click(screen.getByRole('button', { name: 'Make it rose' }));
    await userEvent.keyboard('{Escape}');
    expect(onOpenChange).not.toHaveBeenCalled();
    expect(screen.getByRole('button', { name: 'Change look' })).toHaveFocus();
    expect(nameField().value).toBe('Ledger');

    await userEvent.click(screen.getByRole('button', { name: 'Customize' }));
    await userEvent.selectOptions(screen.getByLabelText('Tone'), 'warm');
    await userEvent.keyboard('{Escape}');
    expect(onOpenChange).not.toHaveBeenCalled();
    expect(screen.queryByText(/warm tone/i)).toBeNull();
    expect(screen.getByRole('button', { name: 'Customize' })).toHaveFocus();

    // The look it shows is still the name's: the rose was put back.
    mockCreate.mockResolvedValueOnce(makeBot({ thread_id: 't-new' }));
    await userEvent.click(screen.getByRole('button', { name: 'Create bot' }));
    await waitFor(() => expect(mockCreate).toHaveBeenCalled());
    expect(mockCreate.mock.calls[0][0].settings?.avatar).toEqual(expect.objectContaining({ hue: 'moss' }));
  });

  it('stores the look changed in the studio', async () => {
    mockCreate.mockResolvedValueOnce(makeBot({ thread_id: 't-new' }));
    renderDialog();
    await describeIt();
    await userEvent.click(screen.getByRole('button', { name: 'Change look' }));
    await userEvent.click(screen.getByRole('button', { name: 'Make it rose' }));
    await userEvent.click(screen.getByRole('button', { name: 'Done' }));
    // Back on the name step, Change look has focus again.
    expect(screen.getByRole('button', { name: 'Change look' })).toHaveFocus();
    // A new name keeps the look the person made.
    await userEvent.click(screen.getByRole('button', { name: /Ledger/ }));
    await userEvent.click(screen.getByRole('button', { name: 'Create bot' }));
    await waitFor(() => expect(mockCreate).toHaveBeenCalled());
    expect(mockCreate.mock.calls[0][0].settings?.avatar).toEqual(expect.objectContaining({ kind: 'character', hue: 'rose' }));
  });
});
