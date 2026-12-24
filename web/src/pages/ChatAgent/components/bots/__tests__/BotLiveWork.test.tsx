import { render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import type { PlanStep } from '@/types/chat';
import { MessageActionsProvider } from '../../messageList/MessageActionsContext';
import { BotLiveTurnContext } from '../BotLiveTurnContext';
import { BotLiveWork } from '../BotLiveWork';
import { ANCHORED_TOGGLE_EVENT } from '../../../utils/anchoredToggle';

type Loose = Record<string, unknown>;

/** A finished web search per index, ordered by index, each with a distinct query. */
function searchReply(count: number, opts: { firstOrder?: number; thoughtAt?: number; snapshots?: Loose[] } = {}): Loose {
  const firstOrder = opts.firstOrder ?? 1;
  const contentSegments: Loose[] = [];
  const toolCallProcesses: Record<string, Loose> = {};
  const reasoningProcesses: Record<string, Loose> = {};
  for (let i = 0; i < count; i++) {
    const id = `call-${firstOrder + i}`;
    contentSegments.push({ type: 'tool_call', order: firstOrder + i, toolCallId: id });
    toolCallProcesses[id] = {
      toolName: 'WebSearch',
      toolCall: { args: { query: `query ${firstOrder + i}` } },
      isInProgress: false,
      toolCallResult: { content: 'ok', artifact: { query: `query ${firstOrder + i}`, results: [{ title: `Result ${firstOrder + i}`, url: 'https://a.com/x' }] } },
    };
  }
  if (opts.thoughtAt !== undefined) {
    contentSegments.push({ type: 'reasoning', order: opts.thoughtAt, reasoningId: 'th' });
    reasoningProcesses.th = { isReasoning: false, content: 'pondering the filings', elapsedMs: 2000 };
  }
  return { contentSegments, toolCallProcesses, reasoningProcesses, ...(opts.snapshots ? { planSnapshots: opts.snapshots } : {}) };
}

interface Props {
  plan?: PlanStep[];
  waiting?: boolean;
  workOpen?: boolean;
  onToggleWork?: () => void;
  onToolCallDetailClick?: (id: string, agentId?: string) => void;
}

function ui(replies: Loose[], { plan = [], waiting = false, workOpen, onToggleWork, onToolCallDetailClick }: Props = {}) {
  return (
    <MessageActionsProvider actions={{ onToolCallDetailClick }}>
      <BotLiveTurnContext value={new Map([[0, replies]])}>
        <BotLiveWork turn={0} plan={plan} waiting={waiting} workOpen={workOpen} onToggleWork={onToggleWork} />
      </BotLiveTurnContext>
    </MessageActionsProvider>
  );
}

function renderWork(replies: Loose[], props: Props = {}) {
  const view = render(ui(replies, props));
  return { ...view, again: (next: Loose[], nextProps: Props = props) => view.rerender(ui(next, nextProps)) };
}

/** The row heads (each a button), oldest first. */
const heads = (container: HTMLElement) => Array.from(container.querySelectorAll<HTMLButtonElement>('.bot-work-head'));
const rowText = (container: HTMLElement) => heads(container).map((h) => h.textContent ?? '');

describe('BotLiveWork', () => {
  it('says "Nothing yet" with no steps and no plan', () => {
    const { container } = renderWork([{}]);
    expect(container.textContent).toContain('Nothing yet');
  });

  it('shows at most 6 rows, the newest, and folds the rest into "N earlier steps"', async () => {
    const user = userEvent.setup();
    const { container } = renderWork([searchReply(9)]);
    expect(heads(container)).toHaveLength(6);
    // Steps 4..9 show; 1..3 are folded.
    expect(rowText(container)[0]).toContain('query 4');
    expect(rowText(container)[5]).toContain('query 9');
    const earlier = screen.getByRole('button', { name: '3 earlier steps' });

    await user.click(earlier);
    expect(heads(container)).toHaveLength(9);
    expect(rowText(container)[0]).toContain('query 1');
    expect(screen.queryByRole('button', { name: /earlier step/ })).toBeNull();
  });

  it('lists the work of its own turn, not another running beside it', () => {
    const view = render(
      <MessageActionsProvider actions={{}}>
        <BotLiveTurnContext value={new Map([[0, [searchReply(2)]], [1, [searchReply(1, { firstOrder: 50 })]]])}>
          <BotLiveWork turn={0} plan={[]} waiting={false} />
        </BotLiveTurnContext>
      </MessageActionsProvider>,
    );
    expect(rowText(view.container)).toEqual([expect.stringContaining('query 1'), expect.stringContaining('query 2')]);
  });

  it('leaves out a message being written: it shows itself', () => {
    const { container } = renderWork([{ ...searchReply(1), pendingToolCallChunks: { 0: { toolName: 'send_message' } } }]);
    expect(heads(container)).toHaveLength(1);
    expect(rowText(container)[0]).toContain('query 1');
  });

  it('keeps a toggled row in place while the turn is followed: each toggle announces itself', async () => {
    const user = userEvent.setup();
    const onToggleWork = vi.fn();
    const { container } = renderWork([searchReply(7)], { onToggleWork });
    const heard = vi.fn();
    container.addEventListener(ANCHORED_TOGGLE_EVENT, heard);
    await user.click(heads(container)[0]);
    await user.click(screen.getByRole('button', { name: '1 earlier step' }));
    await user.click(screen.getByRole('button', { name: 'See the work' }));
    expect(heard).toHaveBeenCalledTimes(3);
    expect(onToggleWork).toHaveBeenCalledTimes(1);
  });

  it('says "1 earlier step" in the singular', () => {
    renderWork([searchReply(7)]);
    expect(screen.getByRole('button', { name: '1 earlier step' })).toBeTruthy();
  });

  it('shows no earlier button for 6 or fewer rows', () => {
    renderWork([searchReply(6)]);
    expect(screen.queryByRole('button', { name: /earlier step/ })).toBeNull();
  });

  it('opens one row at a time: opening another closes the first', async () => {
    const user = userEvent.setup();
    const { container } = renderWork([searchReply(3)]);
    const [a, b] = heads(container);
    expect(a.getAttribute('aria-expanded')).toBe('false');

    await user.click(a);
    expect(a.getAttribute('aria-expanded')).toBe('true');
    expect(b.getAttribute('aria-expanded')).toBe('false');
    expect(await screen.findByText('Result 1')).toBeTruthy();

    await user.click(b);
    expect(a.getAttribute('aria-expanded')).toBe('false');
    expect(b.getAttribute('aria-expanded')).toBe('true');
    expect(await screen.findByText('Result 2')).toBeTruthy();
  });

  it('closes an open row when it is clicked again', async () => {
    const user = userEvent.setup();
    const { container } = renderWork([searchReply(2)]);
    const [a] = heads(container);
    await user.click(a);
    expect(a.getAttribute('aria-expanded')).toBe('true');
    await user.click(a);
    expect(a.getAttribute('aria-expanded')).toBe('false');
  });

  it('keeps an open row that is older than the newest 6 on screen as new rows arrive', async () => {
    const user = userEvent.setup();
    const first = searchReply(6);
    const { container, again } = renderWork([first]);
    // Open the oldest (query 1), the first of exactly 6.
    await user.click(heads(container)[0]);
    expect(heads(container)[0].getAttribute('aria-expanded')).toBe('true');

    // Three new rows: the newest 6 are now 4..9, but the open row 1 must stay.
    again([searchReply(9)]);
    const texts = rowText(container);
    expect(texts[0]).toContain('query 1');
    expect(texts.some((x) => x.includes('query 9'))).toBe(true);
    expect(heads(container)[0].getAttribute('aria-expanded')).toBe('true');
    // The fold begins at the open row, so nothing older than it is hidden: no earlier button.
    expect(screen.queryByRole('button', { name: /earlier step/ })).toBeNull();
    expect(heads(container)).toHaveLength(9);
  });

  it('folds a row away again once it has been shut and newer rows push it out', async () => {
    const user = userEvent.setup();
    const { container, again } = renderWork([searchReply(6)]);
    await user.click(heads(container)[0]);
    again([searchReply(9)]);
    expect(heads(container)).toHaveLength(9);
    await user.click(heads(container)[0]);
    // Shut again, a later render folds it away.
    again([searchReply(10)]);
    expect(heads(container)).toHaveLength(6);
  });

  it('hands a call to the side panel by its tool call id', async () => {
    const user = userEvent.setup();
    const onToolCallDetailClick = vi.fn();
    const { container } = renderWork([searchReply(2)], { onToolCallDetailClick });
    await user.click(heads(container)[1]);
    await user.click(await screen.findByRole('button', { name: 'Open in panel' }));
    expect(onToolCallDetailClick).toHaveBeenCalledTimes(1);
    expect(onToolCallDetailClick).toHaveBeenCalledWith('call-2');
  });

  it('offers no "Open in panel" for a thought', async () => {
    const user = userEvent.setup();
    const { container } = renderWork([searchReply(0, { thoughtAt: 1 })], { onToolCallDetailClick: vi.fn() });
    const [head] = heads(container);
    expect(head.textContent).toContain('Thought for 2s');
    await user.click(head);
    expect(await screen.findByText('pondering the filings')).toBeTruthy();
    expect(screen.queryByRole('button', { name: 'Open in panel' })).toBeNull();
  });

  it('offers no "Open in panel" when the host gives no handler', async () => {
    const user = userEvent.setup();
    const { container } = renderWork([searchReply(1)]);
    await user.click(heads(container)[0]);
    expect(await screen.findByText('Result 1')).toBeTruthy();
    expect(screen.queryByRole('button', { name: 'Open in panel' })).toBeNull();
  });

  it('disables the head of a row with nothing to show', () => {
    // A running search with no query and no result has no detail.
    const r: Loose = {
      contentSegments: [{ type: 'tool_call', order: 1, toolCallId: 'x' }],
      toolCallProcesses: { x: { toolName: 'WebSearch', toolCall: { args: {} }, isInProgress: true } },
    };
    const { container } = renderWork([r]);
    expect((heads(container)[0] as HTMLButtonElement).disabled).toBe(true);
  });

  it('counts the hits beyond 3 in an opened search', async () => {
    const user = userEvent.setup();
    const r = searchReply(1);
    const artifact = ((r.toolCallProcesses as Record<string, Loose>)['call-1'].toolCallResult as Loose).artifact as Loose;
    artifact.results = Array.from({ length: 5 }, (_, i) => ({ title: `H${i + 1}`, url: `https://s${i}.com` }));
    const { container } = renderWork([r], { onToolCallDetailClick: vi.fn() });
    await user.click(heads(container)[0]);
    expect(await screen.findByText('H3')).toBeTruthy();
    expect(screen.queryByText('H4')).toBeNull();
    expect(screen.getByText('2 more')).toBeTruthy();
  });

  describe('with a plan', () => {
    const plan: PlanStep[] = [
      { title: 'Gather filings', status: 'completed' },
      { title: 'Compare margins', status: 'in_progress' },
      { title: 'Write the note', status: 'pending' },
    ];
    const snapshots = (...at: [order: number, statuses: PlanStep['status'][]][]): Loose[] =>
      at.map(([order, statuses]) => ({ order, steps: statuses.map((status, i) => ({ title: `S${i}`, status })) }));

    it('draws the checklist and a "Now" label over the rows', () => {
      const { container } = renderWork([searchReply(2)], { plan });
      const checklist = container.querySelector('[data-agent-plan]') as HTMLElement;
      expect(checklist).toBeTruthy();
      expect(within(checklist).getByText('Compare margins')).toBeTruthy();
      expect(within(container).getByText('Now')).toBeTruthy();
    });

    it('shows only rows at or after where the current plan item began', () => {
      // Rows at orders 1..8; the current item moved at order 5.
      const r = searchReply(8, { snapshots: snapshots([0, ['in_progress', 'pending']], [5, ['completed', 'in_progress']]) });
      const { container } = renderWork([r], { plan });
      expect(rowText(container).map((x) => /query (\d+)/.exec(x)?.[1])).toEqual(['5', '6', '7', '8']);
    });

    it('shows every row while the current item has not moved', () => {
      const r = searchReply(3, { snapshots: snapshots([0, ['in_progress', 'pending']], [2, ['in_progress', 'pending']]) });
      const { container } = renderWork([r], { plan });
      expect(heads(container)).toHaveLength(3);
    });

    it('shows no "Nothing yet" or "Now" when the plan has no rows yet', () => {
      const { container } = renderWork([{}], { plan });
      expect(container.textContent).not.toContain('Nothing yet');
      expect(container.textContent).not.toContain('Now');
      expect(container.querySelector('[data-agent-plan]')).toBeTruthy();
    });

    it('draws no checklist without a plan', () => {
      const { container } = renderWork([searchReply(1)]);
      expect(container.querySelector('[data-agent-plan]')).toBeNull();
      expect(container.textContent).not.toContain('Now');
    });
  });

  describe('foot', () => {
    it('has no foot without onToggleWork', () => {
      const { container } = renderWork([searchReply(1)]);
      expect(container.querySelector('.bot-work-foot')).toBeNull();
    });

    it('says "See the work" and calls onToggleWork when clicked', async () => {
      const user = userEvent.setup();
      const onToggleWork = vi.fn();
      renderWork([searchReply(1)], { onToggleWork, workOpen: false });
      const button = screen.getByRole('button', { name: 'See the work' });
      expect(button.getAttribute('aria-expanded')).toBe('false');
      await user.click(button);
      expect(onToggleWork).toHaveBeenCalledTimes(1);
    });

    it('says "Hide the work" while the work is open', () => {
      renderWork([searchReply(1)], { onToggleWork: vi.fn(), workOpen: true });
      const button = screen.getByRole('button', { name: 'Hide the work' });
      expect(button.getAttribute('aria-expanded')).toBe('true');
      expect(screen.queryByRole('button', { name: 'See the work' })).toBeNull();
    });
  });
});
