import { describe, it, expect, vi } from 'vitest';
import { fireEvent, render, screen } from '@testing-library/react';
import { MemoryRouter } from 'react-router';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import type { ReactNode } from 'react';
import i18n from '@/i18n';

/**
 * A build that carries no pack, answering a call a pack would have claimed (an
 * order the server's gate stopped): the person still sees what is asked, as
 * the generic card with the tool and its arguments, and nothing answers it
 * for them.
 */

vi.mock('virtual:packs/chat', () => ({ default: [] }));
vi.mock('virtual:packs/chatStream', () => ({ default: [] }));
vi.mock('@/hooks/useMcpServers', () => ({ useBrokerages: () => ({ data: [] }) }));

import ToolApprovalCard from '@/pages/ChatAgent/components/ToolApprovalCard';
import { isToolApprovalInterrupt, toolApprovalCards } from '@/pages/ChatAgent/session/interrupts/toolApprovalCard';
import type { ToolApprovalState } from '@/types/chat';
import type { ActionRequest } from '@/types/sse';

const ORDER_REQUEST: ActionRequest = {
  name: 'mcp__moomoo__trading_order_place',
  args: { code: 'US.AAPL', side: 'BUY', qty: '1', price: '100' },
  tool_call_id: 'call-1',
  attempt_id: 'attempt-1',
  order: { action: 'place', mode: 'live', vendor: 'moomoo', instrument: { kind: 'equity', symbol: 'US.AAPL' }, side: 'buy', qty: '1' },
};

function wrap(node: ReactNode) {
  return (
    <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
      <MemoryRouter>{node}</MemoryRouter>
    </QueryClientProvider>
  );
}

describe('an approval no pack claims', () => {
  it('is still routed to a card, which carries none of the pack fields', () => {
    expect(isToolApprovalInterrupt(undefined, ORDER_REQUEST)).toBe(true);
    expect(isToolApprovalInterrupt('order_approval', { name: 'place_order' })).toBe(true);
    const [{ state }] = toolApprovalCards([ORDER_REQUEST], 'int-1', 'fallback');
    expect(state).toEqual({
      toolName: 'mcp__moomoo__trading_order_place', server: 'moomoo', tool: 'trading_order_place',
      args: ORDER_REQUEST.args, interruptId: 'int-1', actionIndex: 0, actionCount: 1,
      toolCallId: 'call-1', attemptId: 'attempt-1', status: 'pending', reason: null,
    });
  });

  it('draws the generic card with the tool and its arguments, even when its data carries a pack payload', () => {
    const data = { ...toolApprovalCards([ORDER_REQUEST], 'int-1', 'f')[0].state, order: ORDER_REQUEST.order } as ToolApprovalState;
    const onApprove = vi.fn();
    const onReject = vi.fn();
    render(wrap(<ToolApprovalCard data={data} onApprove={onApprove} onReject={onReject} />));

    expect(screen.getByTestId('tool-approval-card')).toBeInTheDocument();
    expect(screen.queryByTestId('order-approval-card')).toBeNull();
    expect(screen.getByText(i18n.t('toolArtifact:directTool.approvalTitle'))).toBeInTheDocument();
    expect(screen.getByTestId('tool-approval-card')).toHaveTextContent('moomoo · Trading order place');
    for (const value of ['US.AAPL', 'BUY', '100']) expect(screen.getByText(value)).toBeInTheDocument();
    expect(onApprove).not.toHaveBeenCalled();
    expect(onReject).not.toHaveBeenCalled();

    fireEvent.click(screen.getByText(i18n.t('toolArtifact:directTool.approve')));
    expect(onApprove).toHaveBeenCalledTimes(1);
  });

  it('names a stop nobody can answer now on a replay, rather than asking', () => {
    const data = { ...toolApprovalCards([ORDER_REQUEST], 'int-1', 'f')[0].state, order: ORDER_REQUEST.order } as ToolApprovalState;
    render(wrap(<ToolApprovalCard data={data} />));
    expect(screen.getByText(i18n.t('toolArtifact:directTool.unansweredTitle'))).toBeInTheDocument();
    expect(screen.queryByText(i18n.t('toolArtifact:directTool.approve'))).toBeNull();
  });
});
