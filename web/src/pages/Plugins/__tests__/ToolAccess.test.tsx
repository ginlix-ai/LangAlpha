import { describe, it, expect, vi, beforeEach } from 'vitest';
import { screen, fireEvent, waitFor, within } from '@testing-library/react';
import '@testing-library/jest-dom';
import { renderWithProviders } from '@/test/utils';
import { httpCatalogServer } from '@/test/factories';
import { enUS, zhCN } from '@/test/catalogs';
import {
  readCatalogBindings,
  readToolBindings,
  type CatalogServer,
  type McpOrderMode,
  type McpToolSummary,
} from '@/pages/ChatAgent/utils/api';
import type { Brokerage } from '../brokerages';
import { getTradingPermission } from '@/api/tradingPermission';

/**
 * What the detail panel writes when someone changes how the agent reaches a
 * broker's tools. Every assertion is on the patch body, because precedence
 * lives on the server: the row preset, the per-tool override, and the reset
 * that removes it are three different writes and the panel must send the one
 * the control it drew stands for.
 */

const VENDOR: Brokerage = {
  name: 'moomoo',
  label: 'moomoo',
  url: 'https://mcp.example.com/moomoo',
  site: 'moomoo.com',
  description: '',
  native_callback_only: false,
  exclusive_connection: false,
  capabilities: [
    { key: 'account', tone: 'caution' },
    { key: 'paper_trading', tone: 'caution', rung: true },
    { key: 'trading', tone: 'danger', rung: true },
  ],
};

const TOOLS: McpToolSummary[] = [
  {
    name: 'existing_tool',
    description: '',
    input_schema: {},
    capability: 'account',
    binding: 'direct',
    binding_source: 'override',
    allowed: ['computer', 'direct', 'both'],
    approval: false,
  },
  {
    name: 'sim_trade_account_list',
    description: '',
    input_schema: {},
    capability: 'paper_trading',
    binding: 'direct',
    binding_source: 'group',
    approval: false,
  },
  {
    name: 'sim_trade_input_order',
    description: '',
    input_schema: {},
    capability: 'paper_trading',
    binding: 'direct',
    binding_source: 'policy',
    allowed: ['direct'],
    approval: false,
    order: { action: 'place', mode: 'paper' },
  },
  {
    name: 'trading_order_place',
    description: '',
    input_schema: {},
    capability: 'trading',
    binding: 'direct',
    binding_source: 'policy',
    allowed: ['direct'],
    approval: true,
    order: { action: 'place', mode: 'live' },
  },
  {
    name: 'trading_order_cancel',
    description: '',
    input_schema: {},
    capability: 'trading',
    binding: 'direct',
    binding_source: 'policy',
    allowed: ['direct'],
    approval: true,
    order: { action: 'cancel', mode: 'live' },
  },
  // Restricted without being pinned: a curated vendor permits a tool no
  // capability group names, but only from the computer.
  {
    name: 'vendor_beta_tool',
    description: '',
    input_schema: {},
    capability: null,
    always_denied: false,
    binding: 'computer',
    binding_source: 'default',
    allowed: ['computer'],
    approval: false,
  },
];

// The server answers both halves separately, and the gates read the first: the
// kinds of order the vendor has come off its curation, the tools off a
// discovery that may not have happened. A test swaps either one.
let tools: McpToolSummary[] = TOOLS;
let modes: McpOrderMode[] = ['live', 'paper'];

// Mocked so a read of the level on its own is countable: the switches must not
// make one.
vi.mock('@/api/tradingPermission', () => ({
  getTradingPermission: vi.fn(),
  updateTradingPermission: vi.fn(),
}));

const patch = vi.fn().mockResolvedValue({});
vi.mock('@/hooks/useMcpServers', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/hooks/useMcpServers')>();
  return {
    ...actual,
    useSetMcpServerBinding: () => ({ mutateAsync: patch, isPending: false }),
    useMcpCatalogServerTools: () => ({
      data: { tools, order_modes: modes, discovered_at: null },
      isLoading: false,
      isError: false,
    }),
    useBuiltinMcpServerTools: () => ({ data: undefined, isLoading: false, isError: false }),
    useBrokerages: () => ({ data: [VENDOR], isLoading: false, error: null }),
  };
});

function row(over: Partial<CatalogServer> = {}): CatalogServer {
  return httpCatalogServer({
    name: 'moomoo',
    url: VENDOR.url,
    oauth_status: 'connected',
    granted_capabilities: ['account', 'paper_trading', 'trading'],
    tool_binding: { existing_tool: 'direct' },
    binding_preset: null,
    order_approval: { live: true, paper: false, staged: true },
    // A level that lets orders through, so the live and staged switches are
    // the row's own to flip; the block on the trading permission covers the
    // levels that hold them.
    trading_permission: 'plan_first',
    ...over,
  });
}

async function renderDetail(over: Partial<CatalogServer> = {}) {
  const { ServerDetail } = await import('../components/ServerDetail');
  const { DetailPageProvider } = await import('../components/DetailPage');
  return renderWithProviders(
    <DetailPageProvider value={{ section: 'Connectors' }}>
      <ServerDetail
        data={{ origin: 'brokerage', brokerage: VENDOR, server: row(over) }}
        onClose={() => {}}
      />
    </DetailPageProvider>,
  );
}

// The per-tool control is a segmented row, not a menu: one click is the whole
// change, which is the reason it replaced the select on a broker with 88 tools.
const bindingGroup = (tool: string) =>
  screen.getByRole('group', { name: `How the agent reaches ${tool}` });
const segment = (tool: string, label: string) =>
  within(bindingGroup(tool)).getByRole('button', { name: label });

beforeEach(() => {
  patch.mockClear();
  patch.mockResolvedValue({});
  tools = TOOLS;
  modes = ['live', 'paper'];
  vi.mocked(getTradingPermission).mockClear();
});

describe('the tool access section', () => {
  it('reads an unset preset as the direct switch already being on', async () => {
    await renderDetail();
    const toggle = screen.getByRole('switch', { name: /Use each tool group's default/ });

    expect(toggle).toHaveAttribute('aria-checked', 'true');
    fireEvent.click(toggle);
    await waitFor(() =>
      expect(patch).toHaveBeenCalledWith({
        name: 'moomoo',
        body: { binding_preset: 'computer_only' },
      }),
    );
  });

  it('clears the preset to null when switched back on', async () => {
    await renderDetail({ binding_preset: 'computer_only' });
    const toggle = screen.getByRole('switch', { name: /Use each tool group's default/ });

    expect(toggle).toHaveAttribute('aria-checked', 'false');
    fireEvent.click(toggle);
    await waitFor(() =>
      expect(patch).toHaveBeenCalledWith({
        name: 'moomoo',
        body: { binding_preset: null },
      }),
    );
  });

  // Rows written before this release, and a server of an earlier release, spell
  // the preset `ptc_only` and the binding `ptc`; the API reads both as the
  // new words, so the switch and the segment cannot tell them apart.
  it.each(['computer_only', 'ptc_only'])('reads a stored %s preset as the switch being off', async (stored) => {
    await renderDetail(readCatalogBindings(row({ binding_preset: stored as CatalogServer['binding_preset'] })));
    const toggle = screen.getByRole('switch', { name: /Use each tool group's default/ });

    expect(toggle).toHaveAttribute('aria-checked', 'false');
  });

  it.each(['computer', 'ptc'])('draws a %s binding on the Computer segment', async (word) => {
    const stored = { ...TOOLS[5], binding: word, allowed: [word] } as unknown as McpToolSummary;
    tools = [readToolBindings(stored)];
    await renderDetail();

    expect(segment('vendor_beta_tool', 'Computer')).toHaveAttribute('aria-pressed', 'true');
    expect(segment('vendor_beta_tool', 'Computer')).not.toBeDisabled();
  });

  // A row written before the preset lost its second value may still hold the
  // old string; anything other than `computer_only` is the on position.
  it('reads a legacy stored preset as the switch being on', async () => {
    await renderDetail({ binding_preset: 'order_direct' as unknown as CatalogServer['binding_preset'] });
    const toggle = screen.getByRole('switch', { name: /Use each tool group's default/ });

    expect(toggle).toHaveAttribute('aria-checked', 'true');
  });

  // The approval gates are independent row-wide writes: they say whether an
  // order stops for the user, never where the call runs, so they must not
  // travel with `binding_preset`.
  it('lets the user stop being asked before every live order', async () => {
    await renderDetail();
    const toggle = screen.getByRole('switch', { name: /Ask before every live order/ });

    expect(toggle).toHaveAttribute('aria-checked', 'true');
    fireEvent.click(toggle);
    await waitFor(() =>
      expect(patch).toHaveBeenCalledWith({
        name: 'moomoo',
        body: { order_approval: { live: false } },
      }),
    );
  });

  // The whole point of splitting the switch: paper money and real money are
  // two different answers, and turning one on must not carry this tab's copy
  // of the other back to the server, which merges the mode it was sent.
  it('writes only the mode it changed', async () => {
    await renderDetail();
    const toggle = screen.getByRole('switch', { name: /Ask before every paper order/ });

    expect(toggle).toHaveAttribute('aria-checked', 'false');
    fireEvent.click(toggle);
    await waitFor(() =>
      expect(patch).toHaveBeenCalledWith({
        name: 'moomoo',
        body: { order_approval: { paper: true } },
      }),
    );
  });

  // One switch per kind of order the vendor has, loudest first whichever order
  // the server listed them in: which modes exist is its answer, which one the
  // user reads first is ours. This vendor stages nothing, so there is no
  // switch for a gate that would govern no call.
  it('draws a switch per order kind the vendor has, live first', async () => {
    modes = ['paper', 'live'];
    await renderDetail();
    // The section's own switches: the page's aside carries a workspaces one too.
    const section = screen.getByRole('heading', { name: 'Tool access' }).closest('section') as HTMLElement;
    const labels = within(section)
      .getAllByRole('switch')
      .map((el) => el.getAttribute('aria-label'));

    expect(labels).toEqual([
      "Disable Use each tool group's default",
      'Disable Ask before every live order',
      'Enable Ask before every paper order',
    ]);
  });

  it('offers no order gate on a server that places no order', async () => {
    modes = [];
    tools = TOOLS.filter((tool) => !tool.order);
    await renderDetail();

    expect(screen.queryByRole('switch', { name: /Ask before/ })).toBeNull();
    expect(
      screen.getByRole('switch', { name: /Use each tool group's default/ }),
    ).toBeInTheDocument();
  });

  // Why the gates read the vendor's curation rather than the tool list: a row
  // whose discovery has not run yet still places orders the moment it does,
  // and a switch that appeared only after the snapshot landed would leave the
  // gate unanswerable exactly while the user was setting the connection up.
  it('draws the gates before any tool has been discovered', async () => {
    tools = [];
    await renderDetail();

    expect(
      screen.getByRole('switch', { name: /Ask before every live order/ }),
    ).toHaveAttribute('aria-checked', 'true');
    expect(
      screen.getByRole('switch', { name: /Ask before every paper order/ }),
    ).toHaveAttribute('aria-checked', 'false');
  });

  // Absent is the mode's own default, not one answer for all three: a row
  // stored before the map existed still asks before a live order and still
  // does not ask before a paper one.
  it('reads an absent order_approval as each mode default', async () => {
    await renderDetail({ order_approval: undefined });

    expect(
      screen.getByRole('switch', { name: /Ask before every live order/ }),
    ).toHaveAttribute('aria-checked', 'true');
    expect(
      screen.getByRole('switch', { name: /Ask before every paper order/ }),
    ).toHaveAttribute('aria-checked', 'false');
  });

  // The override is written whole: the row's existing overrides travel with it,
  // so setting one tool never silently drops another's.
  // Only the tool the user touched travels. Carrying the rest of the map is
  // what let a second tab's edit be written back to the version this one read.
  it('writes only the tool it changed, never the stored map', async () => {
    await renderDetail();
    fireEvent.click(segment('sim_trade_account_list', 'Both'));

    await waitFor(() =>
      expect(patch).toHaveBeenCalledWith({
        name: 'moomoo',
        body: { tool_binding_set: { sim_trade_account_list: 'both' } },
      }),
    );
  });

  // The single-tool path stays one interaction: no menu to open, no second
  // click to commit. This is the assertion that a bulk affordance did not
  // quietly cost the common case an extra step.
  it('changes one tool in a single click', async () => {
    await renderDetail();
    fireEvent.click(segment('sim_trade_account_list', 'Computer'));

    await waitFor(() => expect(patch).toHaveBeenCalledTimes(1));
    expect(patch).toHaveBeenCalledWith({
      name: 'moomoo',
      body: { tool_binding_set: { sim_trade_account_list: 'computer' } },
    });
  });

  it('draws the binding in force as the pressed segment', async () => {
    await renderDetail();

    expect(segment('existing_tool', 'Direct')).toHaveAttribute('aria-pressed', 'true');
    expect(segment('existing_tool', 'Computer')).toHaveAttribute('aria-pressed', 'false');
  });

  it('offers only Direct on a live order tool the server pins to direct', async () => {
    // The server answers `computer` or `both` on a live order tool with a 422, so
    // the row says where the tool runs rather than let the user find out by
    // picking a value that comes straight back.
    await renderDetail();

    expect(segment('trading_order_place', 'Computer')).toBeDisabled();
    expect(segment('trading_order_place', 'Both')).toBeDisabled();
    expect(segment('trading_order_place', 'Direct')).not.toBeDisabled();
    expect(
      screen.getAllByText('Pinned to Direct so each order is one call the app can show.')
        .length,
    ).toBeGreaterThan(0);
  });

  // The enable rule is `allowed`, not the pin: an option outside the list is
  // disabled and one inside it is not, whichever direction the server chose.
  it('disables exactly the options outside allowed', async () => {
    await renderDetail();

    for (const name of ['Computer', 'Direct', 'Both']) {
      expect(segment('existing_tool', name)).not.toBeDisabled();
    }
    expect(segment('trading_order_place', 'Direct')).not.toBeDisabled();
    expect(segment('trading_order_place', 'Computer')).toBeDisabled();
  });

  // A response without `allowed` is a stale one, not a locked tool: every
  // option stays live so an older server never freezes the whole control.
  it('treats a missing allowed list as unrestricted', async () => {
    await renderDetail();

    for (const name of ['Computer', 'Direct', 'Both']) {
      expect(segment('sim_trade_account_list', name)).not.toBeDisabled();
    }
  });

  // `allowed` is the whole rule the row draws, on a restriction that is not a
  // pin: a tool no capability group names is reachable from the computer and
  // nowhere else, and the row still says which three answers exist.
  it('greys out the paths a restricted tool refuses without pinning it', async () => {
    await renderDetail();

    expect(segment('vendor_beta_tool', 'Computer')).not.toBeDisabled();
    expect(segment('vendor_beta_tool', 'Direct')).toBeDisabled();
    expect(segment('vendor_beta_tool', 'Both')).toBeDisabled();
  });

  // No badge on a tool that never asks, or every row would carry one.
  it('marks exactly the tools that ask first', async () => {
    await renderDetail();

    expect(screen.getAllByText('asks first')).toHaveLength(2);
  });

  // Which money a tool moves is the cost of the call, so it is said on the row
  // that decides how the call is made. A tool that touches no order carries no
  // badge, and a kind this vendor does not have appears nowhere.
  it('badges each order tool with the kind of order it acts on', async () => {
    await renderDetail();

    expect(screen.getAllByText('Live')).toHaveLength(2);
    expect(screen.getAllByText('Paper')).toHaveLength(1);
    expect(screen.queryByText('Staged')).toBeNull();
  });

  it('resets an overridden tool by naming it, not by writing the default', async () => {
    await renderDetail();
    fireEvent.click(
      screen.getByRole('button', { name: 'Reset existing_tool to the row default' }),
    );

    await waitFor(() =>
      expect(patch).toHaveBeenCalledWith({
        name: 'moomoo',
        body: { tool_binding_unset: ['existing_tool'] },
      }),
    );
  });

  // A stored key may be a differently cased or padded spelling of the
  // discovered name. Reconciling that is the server's job now: it reads the
  // map folded, and the delta names the tool rather than carrying the map, so
  // the page has no spellings to reconcile. Covered by ``merge_overrides``.

  it('shows the server refusal in the words the server sent', async () => {
    patch.mockRejectedValueOnce({
      response: {
        data: {
          detail:
            "'trading_order_place' places live orders, so it runs only as a direct call and cannot be bound from the sandbox",
        },
      },
    });
    await renderDetail();
    fireEvent.click(segment('sim_trade_account_list', 'Both'));

    expect(
      await screen.findByText(
        "'trading_order_place' places live orders, so it runs only as a direct call and cannot be bound from the sandbox",
      ),
    ).toBeInTheDocument();
  });
});

/**
 * Under the trading permission the live and staged gates can only tighten.
 * The server refuses a `false` while the level asks, so the switch says where
 * the real control is instead of offering a write that comes back as a 422.
 */
describe('the order gates under a trading permission', () => {
  const NOTHING_ASKS = { live: false, paper: false, staged: false };

  it('holds live and staged on under a level that asks, whatever is stored', async () => {
    modes = ['live', 'paper', 'staged'];
    await renderDetail({ trading_permission: 'approve_each', order_approval: NOTHING_ASKS });

    for (const name of [/Ask before every live order/, /Ask before staging/]) {
      const toggle = screen.getByRole('switch', { name });
      expect(toggle).toHaveAttribute('aria-checked', 'true');
      expect(toggle).toBeDisabled();
    }
    const paper = screen.getByRole('switch', { name: /Ask before every paper order/ });
    expect(paper).toHaveAttribute('aria-checked', 'false');
    expect(paper).not.toBeDisabled();
    for (const link of screen.getAllByRole('link', { name: 'change your trading permission' })) {
      expect(link).toHaveAttribute('href', '/settings?tab=trading#trading-permission');
    }
  });

  it('lets a level that skips approval be tightened for one connection', async () => {
    await renderDetail({ trading_permission: 'plan_first', order_approval: NOTHING_ASKS });
    const toggle = screen.getByRole('switch', { name: /Ask before every live order/ });

    expect(toggle).toHaveAttribute('aria-checked', 'false');
    expect(
      screen.getByText(/Your trading permission can let live orders go out without your approval/),
    ).toBeInTheDocument();
    fireEvent.click(toggle);
    await waitFor(() =>
      expect(patch).toHaveBeenCalledWith({
        name: 'moomoo',
        body: { order_approval: { live: true } },
      }),
    );
  });

  // The level rides on the row, read together with the `order_approval` the
  // server folded with it. A second read of the permission would leave the
  // switch free until it answered (or forever, if it failed), and a click in
  // that window comes back as a 422.
  it('locks from the row on first paint, without reading the permission itself', async () => {
    await renderDetail({ trading_permission: 'no_trading', order_approval: NOTHING_ASKS });

    const live = screen.getByRole('switch', { name: /Ask before every live order/ });
    expect(live).toHaveAttribute('aria-checked', 'true');
    expect(live).toBeDisabled();
    expect(getTradingPermission).not.toHaveBeenCalled();
  });

  // The server names what it holds, which the live level alone cannot say of paper.
  it('locks the modes the row says are held, paper among them', async () => {
    modes = ['live', 'paper', 'staged'];
    await renderDetail({
      trading_permission: 'autonomous',
      order_approval: { live: false, paper: true, staged: false },
      order_approval_held: ['paper'],
    });
    expect(screen.getByRole('switch', { name: /Ask before every paper order/ })).toBeDisabled();
    expect(screen.getByRole('switch', { name: /Ask before every live order/ })).toBeEnabled();
  });

  // A backend from before the level sends rows without it, as while a deploy
  // has landed the web first. That backend honors the stored map as written,
  // so the switches read from it and nothing claims a gate that is not there.
  it('reads a row without a level from the stored map, unlocked', async () => {
    modes = ['live', 'paper', 'staged'];
    await renderDetail({
      trading_permission: undefined,
      order_approval: { live: false, paper: false, staged: true },
    });

    const live = screen.getByRole('switch', { name: /Ask before every live order/ });
    expect(live).toHaveAttribute('aria-checked', 'false');
    expect(live).not.toBeDisabled();
    const staged = screen.getByRole('switch', { name: /Ask before staging/ });
    expect(staged).toHaveAttribute('aria-checked', 'true');
    expect(staged).not.toBeDisabled();
    expect(screen.queryByRole('link', { name: 'change your trading permission' })).toBeNull();
    fireEvent.click(live);
    await waitFor(() =>
      expect(patch).toHaveBeenCalledWith({
        name: 'moomoo',
        body: { order_approval: { live: true } },
      }),
    );
  });
});

/**
 * The three gates sit stacked in one list, and the only thing telling a reader
 * which money each one governs is its label. Two of them sharing a word would
 * be the single switch they were split out of, with the user answering for
 * real money while reading about paper. Pinned in both catalogs because the
 * tree-wide sweep only checks that a key resolves, not that it says something
 * different from the key above it.
 */
describe('the order gate copy', () => {
  it.each([
    ['en-US', enUS],
    ['zh-CN', zhCN],
  ])('gives every order kind its own words in %s', (_name, catalog) => {
    const detail = (
      catalog as { plugins: { detail: Record<string, string> } }
    ).plugins.detail;
    const written = ['Live', 'Paper', 'Staged'].flatMap((mode) => [
      detail[`orderApproval${mode}`],
      detail[`orderApproval${mode}Desc`],
      detail[`orderMode${mode}`],
    ]);
    for (const line of written) expect(typeof line).toBe('string');
    expect(new Set(written).size).toBe(written.length);
  });
});
