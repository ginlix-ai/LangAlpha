/**
 * What an order rested on, as a person reads it: the reason in full before
 * they approve, each file by the version used, and the copy itself opened
 * whatever became of the original since.
 */
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { act, fireEvent, screen, waitFor, within } from '@testing-library/react';
import '@testing-library/jest-dom';
import { renderWithProviders } from '@/test/utils';
import { api } from '@/api/client';
import ToolApprovalCard from '@/pages/ChatAgent/components/ToolApprovalCard';
import { MessageActionsProvider } from '@/pages/ChatAgent/components/messageList/MessageActionsContext';
import { WorkspaceProvider } from '@/pages/ChatAgent/contexts/WorkspaceContext';
import { invalidateDriveSpace } from '@/hooks/useDrive';
import { OrderDetail } from '@/pages/Orders/components/OrderDetail';
import type { ToolApprovalState } from '@/types/chat';
import type { OrderFile, OrderRationale } from '@/types/orders';
import { OrderReceiptCard } from '../../chat/orders/OrderReceiptCard';
import { KEPT_FILE_TAB } from '../keptFileTabName';

vi.mock('@/contexts/AuthContext', () => ({ useAuth: () => ({ userId: 'local-dev-user' }) }));
vi.mock('@/hooks/useMcpServers', () => ({ useBrokerages: () => ({ data: [{ name: 'moomoo', label: 'moomoo' }] }) }));
vi.mock('@/contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'light' }) }));

const file = (over: Partial<OrderFile> = {}): OrderFile => ({
  name: 'Apple.md', mime_type: 'text/markdown', size: 6144, sha256: 'a1', saved_at: '2026-12-31T18:27:00Z',
  source: 'drive', path: 'Apple.md', space_id: 's1', entry_id: 'e1', seq: 3, memo: true, ...over,
});
const SHEET = file({ name: 'Valuation.csv', mime_type: 'text/csv', size: 2048, sha256: 'b2', source: 'workspace', path: 'work/Valuation.csv', workspace_id: 'w1', space_id: null, entry_id: null, seq: null, memo: false });
const MEMO: OrderRationale = {
  reason: 'Trim account 12345678 into strength at $345.',
  files: [file(), SHEET],
  plan: { plan_id: 'p1', name: 'Trim Apple', reason: 'Sell up to 80 shares.', edited: true, files: [file({ name: 'Plan.md', sha256: 'c3', entry_id: 'e3', seq: 1 })] },
};
const ORDER = {
  action: 'place' as const, mode: 'live' as const, vendor: 'moomoo', account_ref: '12345678', asset_class: 'equity' as const,
  instrument: { kind: 'equity' as const, symbol: 'AAPL' }, side: 'sell' as const, qty: '40', order_type: 'limit' as const, limit_price: '345', currency: 'USD',
};
const asked = (rationale: OrderRationale | null): ToolApprovalState => ({
  status: 'pending', toolName: 'mcp__moomoo__trading_order_place', server: 'moomoo', tool: 'trading_order_place', args: {},
  interruptId: 'i1', actionIndex: 0, actionCount: 1, toolCallId: 'c1', attemptId: 'o1', order: { ...ORDER, rationale },
});
const row = (over: object = {}) => ({
  attempt_id: 'o1', thread_id: null, vendor: 'moomoo', server: 'moomoo', tool: 'trading_order_place', action: 'place', mode: 'live',
  account_ref: '12345678', asset_class: 'equity', order: ORDER, status: 'filled', approval_required: false, rationale: MEMO,
  created_at: '2026-12-31T18:27:00Z', dispatched_at: '2026-12-31T18:27:05Z', completed_at: '2026-12-31T18:28:00Z', updated_at: null, ...over,
});

/** What each route answers; a missing one is a 404. */
let answers: Record<string, unknown>;
beforeEach(() => {
  answers = { '/api/v1/orders/o1/files': { items: [] } };
  vi.spyOn(api, 'get').mockImplementation(async (url: string) => {
    if (!(url in answers)) throw Object.assign(new Error('404'), { response: { status: 404, data: {}, headers: {} } });
    const data = answers[url];
    if (data instanceof Error) throw data;
    return { data } as never;
  });
});

const card = (rationale: OrderRationale | null, { open, workspaceId = 'w1' }: { open?: (target: object) => void; workspaceId?: string | null } = {}) =>
  renderWithProviders(
    <WorkspaceProvider workspaceId={workspaceId} downloadFile={null}>
      <MessageActionsProvider actions={{ onOpenPackTab: open }}>
        <ToolApprovalCard data={asked(rationale)} onApprove={vi.fn()} onReject={vi.fn()} />
      </MessageActionsProvider>
    </WorkspaceProvider>,
  );

describe('on the card that asks', () => {
  it('says why in full, with each file and the plan it follows, and no account number', () => {
    card(MEMO);
    const rationale = screen.getByTestId('order-rationale');
    expect(rationale).toHaveTextContent('Trim account ••••5678 into strength at $345.');
    expect(within(rationale).getByRole('button', { name: 'Apple.md Memo · v3' })).toBeInTheDocument();
    expect(within(rationale).getByRole('button', { name: /^Valuation\.csv 2/ })).toBeInTheDocument();
    expect(within(rationale).getByTestId('order-rationale-plan')).toHaveTextContent(/Trim Apple.*Sell up to 80 shares\..*Written before you changed the plan's limits\./);
  });

  it('lists a file once where the order and its plan both have it, and both where they differ', () => {
    card({ ...MEMO, plan: { ...MEMO.plan!, files: [file(), file({ sha256: 'd4', seq: 1 })] } });
    const plan = within(screen.getByTestId('order-rationale-plan'));
    expect(plan.getAllByRole('button')).toHaveLength(1);
    expect(plan.getByRole('button', { name: 'Apple.md Memo · v1' })).toBeInTheDocument();
  });

  it('lists the plan\'s file too where it holds the same bytes from another place', () => {
    const copy = { ...SHEET, path: 'old/Valuation.csv' };
    card({ ...MEMO, plan: { ...MEMO.plan!, files: [SHEET, copy] } });
    expect(screen.getAllByRole('button', { name: /^Valuation\.csv/ })).toHaveLength(2);
  });

  it('lists a Drive file made again at the same path as the other file it is', () => {
    card({ ...MEMO, files: [file()], plan: { ...MEMO.plan!, files: [file({ entry_id: 'e9' })] } });
    expect(screen.getAllByRole('button', { name: 'Apple.md Memo · v3' })).toHaveLength(2);
  });

  it('draws nothing for an order that came with none', () => {
    card(null);
    expect(screen.queryByTestId('order-rationale')).toBeNull();
    card({ reason: null, files: [], plan: null });
    expect(screen.queryByTestId('order-rationale')).toBeNull();
  });

  it('opens a file beside the chat, as the order kept it', () => {
    const open = vi.fn();
    card(MEMO, { open });
    fireEvent.click(screen.getByRole('button', { name: 'Apple.md Memo · v3' }));
    expect(open).toHaveBeenCalledWith({ kind: 'pack', packKind: KEPT_FILE_TAB, ask: { by: { kind: 'order', id: 'o1' }, file: MEMO.files![0] } });
  });

  it('opens it over the page where there is no panel', async () => {
    answers['/api/v1/orders/o1/files/a1'] = new Blob(['# Apple preview']);
    card(MEMO);
    fireEvent.click(screen.getByRole('button', { name: 'Apple.md Memo · v3' }));
    expect(await within(await screen.findByRole('dialog')).findByRole('heading', { name: 'Apple preview' })).toBeInTheDocument();
  });

  it('names the files on a share and opens none', () => {
    card(MEMO, { workspaceId: null, open: vi.fn() });
    expect(screen.getByText('Apple.md')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /Apple\.md/ })).toBeNull();
  });
});

describe('on the receipt', () => {
  it('keeps the reason and the files, the only account of them for an order that never asked', () => {
    const artifact = { type: 'order_receipt', order_receipt: { attempt_id: 'o1', vendor: 'moomoo', action: 'place', mode: 'live', account_ref: '12345678', order: { ...ORDER, rationale: MEMO }, outcome: { status: 'filled' } } };
    const open = vi.fn();
    renderWithProviders(
      <WorkspaceProvider workspaceId="w1" downloadFile={null}>
        <MessageActionsProvider actions={{ onOpenPackTab: open }}><OrderReceiptCard artifact={artifact} /></MessageActionsProvider>
      </WorkspaceProvider>,
    );
    expect(screen.getByTestId('order-rationale-reason')).toHaveTextContent('Trim account ••••5678 into strength');
    fireEvent.click(within(screen.getByTestId('order-rationale-files')).getByRole('button', { name: 'Apple.md' }));
    expect(open).toHaveBeenCalledOnce();
  });

  it('names the plan the order follows where nothing else on it does', () => {
    const receipt = (plan: object | null) => ({ type: 'order_receipt', order_receipt: {
      attempt_id: 'o1', vendor: 'moomoo', action: 'place', mode: 'live', account_ref: '12345678',
      order: { ...ORDER, plan, rationale: { reason: null, files: [], plan: MEMO.plan } }, outcome: { status: 'filled' },
    } });
    const { unmount } = renderWithProviders(<OrderReceiptCard artifact={receipt({ plan_id: 'p2', name: 'Ladder' })} />);
    expect(screen.getByTestId('order-rationale-plan')).toHaveTextContent('Plan Trim Apple');
    unmount();
    renderWithProviders(<OrderReceiptCard artifact={receipt({ plan_id: 'p1', name: 'Trim Apple' })} />);
    expect(screen.queryByTestId('order-rationale-plan')).toBeNull();
  });
});

describe('in the order\'s record', () => {
  const detail = (over: object = {}, valuesHidden = false) => {
    answers['/api/v1/orders/o1'] = row(over);
    return renderWithProviders(<OrderDetail attemptId="o1" valuesHidden={valuesHidden} onClose={vi.fn()} />);
  };

  it('says a newer version exists, and that a deleted memo is gone, beside the version used', async () => {
    answers['/api/v1/orders/o1/files'] = { items: [
      { space_id: 's1', entry_id: 'e1', path: 'moved/Apple.md', seq: 5 },
      { space_id: 's1', entry_id: 'e3', path: null, seq: null },
    ] };
    detail();
    expect(await screen.findByRole('button', { name: 'Apple.md Memo · v3 Now v5' })).toBeInTheDocument();
    expect(await screen.findByRole('button', { name: 'Plan.md Memo · v1 Deleted from Drive' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: /^Valuation\.csv Saved Dec 31/ })).toBeInTheDocument();
  });

  it('hears of a change to the Drive while it is open', async () => {
    answers['/api/v1/orders/o1/files'] = { items: [{ space_id: 's1', entry_id: 'e1', path: 'Apple.md', seq: 3 }] };
    const { queryClient } = detail();
    expect(await screen.findByRole('button', { name: 'Apple.md Memo · v3' })).toBeInTheDocument();
    answers['/api/v1/orders/o1/files'] = { items: [{ space_id: 's1', entry_id: 'e1', path: 'Apple.md', seq: 4 }] };
    act(() => invalidateDriveSpace(queryClient, 's1'));
    expect(await screen.findByRole('button', { name: 'Apple.md Memo · v3 Now v4' })).toBeInTheDocument();
  });

  it('says so beside each, where the order and its plan used two versions of one memo', async () => {
    answers['/api/v1/orders/o1/files'] = { items: [{ space_id: 's1', entry_id: 'e1', path: 'Apple.md', seq: 5 }] };
    detail({ rationale: { ...MEMO, plan: { ...MEMO.plan!, files: [file({ sha256: 'a0', seq: 1 })] } } });
    expect(await screen.findByRole('button', { name: 'Apple.md Memo · v3 Now v5' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Apple.md Memo · v1 Now v5' })).toBeInTheDocument();
  });

  it('names the plan that let it out only where the order follows another', async () => {
    const { unmount } = detail({ plan: { plan_id: 'p1', name: 'Trim Apple' } });
    await screen.findByTestId('order-rationale');
    expect(screen.queryByText(/^Under your plan/)).toBeNull();
    unmount();
    detail({ attempt_id: 'o1', plan: { plan_id: 'p9', name: 'Ladder' } });
    expect(await screen.findByText('Under your plan “Ladder”')).toBeInTheDocument();
    expect(screen.getByTestId('order-rationale-plan')).toHaveTextContent('Trim Apple');
  });

  it('comes back to the row it was opened from where a change kept the same file', async () => {
    answers['/api/v1/orders/o2/files'] = { items: [] };
    answers['/api/v1/orders/o2/files/a1'] = new Blob(['# Apple preview']);
    detail({ status: 'working', amendments: [{
      attempt_id: 'o2', action: 'replace', order: { ...ORDER, limit_price: '350' }, dispatched_at: '2026-12-31T18:27:30Z',
      rationale: { reason: 'The bid moved up.', files: [file()] },
    }] });
    const inStep = async () => within((await screen.findByText('The bid moved up.')).closest('li')!).getByRole('button', { name: /^Apple\.md/ });
    fireEvent.click(await inStep());
    fireEvent.click(await screen.findByRole('button', { name: 'Back to the order' }));
    const row = await inStep();
    await waitFor(() => expect(row).toHaveFocus());
  });

  it('says nothing of a file the reader can no longer look for', async () => {
    detail();
    expect(await screen.findByRole('button', { name: 'Apple.md Memo · v3' })).toBeInTheDocument();
  });

  it('opens the copy in the panel\'s place, links to the version used, and comes back to its row', async () => {
    answers['/api/v1/orders/o1/files'] = { items: [{ space_id: 's1', entry_id: 'e1', path: 'moved/Apple.md', seq: 5 }] };
    answers['/api/v1/orders/o1/files/a1'] = new Blob(['# Apple preview']);
    detail();
    fireEvent.click(await screen.findByRole('button', { name: /^Apple\.md/ }));
    expect(await screen.findByRole('heading', { name: 'Apple preview' })).toBeInTheDocument();
    expect(screen.getByRole('link', { name: 'Open in Drive' })).toHaveAttribute('href', '/drive?space=s1&file=moved%2FApple.md&v=3');
    const back = screen.getByRole('button', { name: 'Back to the order' });
    expect(back).toHaveFocus();
    fireEvent.click(back);
    expect(await screen.findByTestId('order-rationale')).toBeInTheDocument();
    await waitFor(() => expect(screen.getByRole('button', { name: /^Apple\.md/ })).toHaveFocus());
  });

  it('says why a file from a place no longer shared does not open', async () => {
    answers['/api/v1/orders/o1/files/a1'] = Object.assign(new Error('403'), { response: { status: 403, data: new Blob(), headers: {} } });
    detail();
    fireEvent.click(await screen.findByRole('button', { name: /^Apple\.md/ }));
    expect(await screen.findByText('This file came from a place you no longer have access to.')).toBeInTheDocument();
  });

  it('hides the figures in the words with the order\'s own', async () => {
    detail({}, true);
    const rationale = await screen.findByTestId('order-rationale');
    expect(rationale).toHaveTextContent('into strength at $••••');
    expect(rationale).not.toHaveTextContent('345');
  });

  it('puts a change\'s own reason and files on the step that made it', async () => {
    answers['/api/v1/orders/o2/files'] = { items: [] };
    detail({ status: 'working', amendments: [{
      attempt_id: 'o2', action: 'replace', order: { ...ORDER, limit_price: '350' }, dispatched_at: '2026-12-31T18:27:30Z',
      rationale: { reason: 'The bid moved up.', files: [file({ name: 'Tape.md', sha256: 'd4', seq: 2 })] },
    }] });
    const step = (await screen.findByText('The bid moved up.')).closest('li')!;
    expect(within(step).getByRole('button', { name: 'Tape.md Memo · v2' })).toBeInTheDocument();
  });

  it('gives a change the thesis and files of the plan it followed, its figures hidden with the order\'s', async () => {
    answers['/api/v1/orders/o2/files'] = { items: [] };
    const plan = { plan_id: 'p2', name: 'Ladder to $400', reason: 'Scale out above $390.', edited: false, files: [file({ name: 'Ladder.md', sha256: 'e5', seq: 1 })] };
    detail({ status: 'working', amendments: [{
      attempt_id: 'o2', action: 'replace', order: { ...ORDER, limit_price: '350' }, dispatched_at: '2026-12-31T18:27:30Z',
      plan: { plan_id: 'p3', name: 'Sell into earnings' }, rationale: { reason: null, files: [], plan },
    }] }, true);
    const step = (await screen.findByText('Ladder to $••••')).closest('li')!;
    expect(step).toHaveTextContent('Scale out above $••••');
    expect(step).toHaveTextContent('Under your plan “Sell into earnings”');
    fireEvent.click(within(step).getByRole('button', { name: 'Ladder.md Memo · v1' }));
    await waitFor(() => expect(api.get).toHaveBeenCalledWith('/api/v1/orders/o2/files/e5', expect.anything()));
  });
});
