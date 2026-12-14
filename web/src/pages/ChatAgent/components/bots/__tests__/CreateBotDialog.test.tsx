/**
 * Creating a bot: the handle follows the name until the person writes one,
 * a taken handle is said at the handle field, suggestions that fail still
 * leave a form to fill, and a made bot opens its conversation. A person not
 * sure what it is for goes on with no description. Where it works and its
 * model are picked in the short view, as the composer picks them; Customize
 * holds the rest, and its summary says what was chosen.
 */
import { describe, expect, it, vi, beforeEach } from 'vitest';
import { render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import '@testing-library/jest-dom';
import { QueryClientProvider } from '@tanstack/react-query';
import { MemoryRouter, Route, Routes, useLocation } from 'react-router';
import CreateBotDialog from '../CreateBotDialog';
import { botsClient, makeBot } from './fixtures';

vi.mock('@/api/bots', () => ({
  listBots: vi.fn(),
  listBotThreads: vi.fn(),
  suggestBot: vi.fn(),
  createBot: vi.fn(),
  updateBot: vi.fn(),
  deleteBot: vi.fn(),
}));
const WORKSPACES = [
  { workspace_id: 'ws-semis', name: 'Semis coverage' },
  { workspace_id: 'ws-banks', name: 'Banks' },
];
vi.mock('@/hooks/useWorkspace', () => ({
  useWorkspace: (id: string | null) => ({ data: WORKSPACES.find((w) => w.workspace_id === id) }),
}));
vi.mock('@/hooks/useWorkspaces', () => ({
  useWorkspaces: () => ({ data: { workspaces: WORKSPACES } }),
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
    effective: { reasoning_effort: 'low', fast_mode: null },
  }),
}));
vi.mock('@/hooks/usePayerLabel', () => ({ usePayerLabel: () => () => '' }));
vi.mock('@/hooks/useIsMobile', () => ({ useIsMobile: () => false }));
vi.mock('@/hooks/useAccount', () => ({
  useAccount: () => ({
    organization: null, policy: null, unknown: false, suspended: false, organizationName: null,
    setterName: () => ({ start: '', mid: '' }),
  }),
}));
import { createBot, suggestBot } from '@/api/bots';
const mockSuggest = vi.mocked(suggestBot);
const mockCreate = vi.mocked(createBot);

function Where() {
  return <div data-testid="where">{useLocation().pathname}</div>;
}

function renderDialog() {
  const onOpenChange = vi.fn();
  render(
    <QueryClientProvider client={botsClient({ bots: [] })}>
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

const nameField = () => screen.getByLabelText('Name') as HTMLInputElement;
const handleField = () => screen.getByLabelText('Handle') as HTMLInputElement;

describe('CreateBotDialog', () => {
  beforeEach(() => {
    vi.clearAllMocks();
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
      name: 'Remy', handle: 'remy', settings: { keeps_description: true },
    }));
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

    await userEvent.click(screen.getByRole('button', { name: 'Create bot' }));
    await waitFor(() => expect(mockCreate).toHaveBeenCalledWith({
      description: 'Watch the chip names I follow',
      name: 'Scout',
      handle: 'semis-scout',
      reach: 'workspace',
      workspace_id: 'ws-banks',
      model: 'deepseek-pro',
      effort: 'high',
    }));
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
});

