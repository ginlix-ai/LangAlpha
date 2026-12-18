/**
 * What a bot hands the person, drawn in its chat's attachment language: files
 * as rows under the message, a hand-off's card at a bubble's width and the
 * threads it handed work to as rows. Every other thread, and a subagent's tab
 * opened from a bot's chat, keeps the regular look. Runs the real catalogs,
 * so a key the bots namespace lacks fails here.
 */
import React from 'react';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { fireEvent, screen, within } from '@testing-library/react';
import '@testing-library/jest-dom';
import { createTestQueryClient, renderWithProviders } from '@/test/utils';
import { queryKeys } from '@/lib/queryKeys';
import { TranscriptDisplayContext, DEFAULT_TRANSCRIPT_DISPLAY } from '@/lib/transcriptDisplay';
import { SubagentLane } from '../../chatView/SubagentLane';
import { TurnFileCards } from '../../messageList/TurnFileCards';
import { HandoffApproval } from '../../analystHandoff/HandoffApproval';
import { BotHandoffBlock } from '../../analystHandoff/BotHandoff';
import type { HandoffView } from '../../analystHandoff/handoffModel';
import type { TurnFile } from '../../../utils/turnFiles';

const approveAlways = vi.hoisted(() => ({ fn: vi.fn((then: () => void) => then()) }));
vi.mock('@/hooks/useAutoApprove', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/hooks/useAutoApprove')>();
  return { AUTO_APPROVE: actual.AUTO_APPROVE, useApproveAlways: () => ({ approveAlways: approveAlways.fn, saving: false }) };
});

const BOT = { ...DEFAULT_TRANSCRIPT_DISPLAY, bot: { sendsMessages: true, name: 'Kit' } };

function inBot(ui: React.ReactElement, lane = 'main', queryClient = createTestQueryClient()) {
  return renderWithProviders(
    <TranscriptDisplayContext value={BOT}>
      {lane === 'main' ? ui : <SubagentLane lane={lane}>{ui}</SubagentLane>}
    </TranscriptDisplayContext>,
    { queryClient },
  );
}

const files = (n: number): TurnFile[] => Array.from({ length: n }, (_, i) => ({ path: `out/file-${i + 1}.md` }));

beforeEach(() => { approveAlways.fn.mockClear(); });

describe('files in a bot chat', () => {
  it('attaches one row per file, and the row opens it', () => {
    const onOpenFile = vi.fn();
    inBot(<TurnFileCards files={[{ path: 'out/notes.md', stats: { added: 3, removed: 1 } }]} onOpenFile={onOpenFile} />);
    const block = screen.getByTestId('turn-files');
    expect(block).toHaveAttribute('data-bot-attachment');
    const row = screen.getByRole('button', { name: 'Open out/notes.md' });
    // The kind, and that an edit updated it, describe the row.
    expect(row).toHaveAccessibleDescription('Document · MD · updated +3 -1');
    fireEvent.click(row);
    expect(onOpenFile).toHaveBeenCalledWith('out/notes.md', undefined, undefined);
  });

  it('keeps the deck\'s other actions behind each row\'s overflow button', () => {
    inBot(<TurnFileCards files={files(2)} onOpenFile={vi.fn()} onDownloadFile={vi.fn()} />);
    expect(screen.getByRole('button', { name: 'More actions for file-1.md' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'More actions for file-2.md' })).toBeInTheDocument();
  });

  it('shows three of five, and the rest one row away', () => {
    inBot(<TurnFileCards files={files(5)} onOpenFile={vi.fn()} />);
    expect(screen.getAllByRole('button', { name: /^Open out\// })).toHaveLength(3);
    const more = screen.getByRole('button', { name: '2 more files' });
    expect(more).toHaveAttribute('aria-expanded', 'false');
    fireEvent.click(more);
    expect(screen.getAllByRole('button', { name: /^Open out\// })).toHaveLength(5);
    expect(screen.getByRole('button', { name: 'Show fewer' })).toHaveAttribute('aria-expanded', 'true');
  });

  it('shows a fourth file rather than a row saying one more', () => {
    inBot(<TurnFileCards files={files(4)} onOpenFile={vi.fn()} />);
    expect(screen.getAllByRole('button', { name: /^Open out\// })).toHaveLength(4);
    expect(screen.queryByRole('button', { name: /more file/ })).toBeNull();
  });

  it('keeps the deck in a subagent tab opened from the bot, and everywhere else', () => {
    inBot(<TurnFileCards files={files(2)} onOpenFile={vi.fn()} />, 'sub-1');
    expect(screen.getByTestId('turn-files')).not.toHaveAttribute('data-bot-attachment');
  });
});

describe('a hand-off in a bot chat', () => {
  it('asks with Decline and Hand off, and keeps Always allow in the Hand off menu', () => {
    const onApprove = vi.fn();
    const onReject = vi.fn();
    inBot(
      <HandoffApproval
        proposal={{ status: 'pending', question: 'Compare NVDA vs AMD', report_back: true, workspace_name: 'Smoke test', model: 'm', effort: 'high' }}
        onApprove={onApprove}
        onReject={onReject}
      />,
    );
    const card = screen.getByText(/Hand off to a thread/).closest('[data-handoff-approval]') as HTMLElement;
    expect(card).toHaveClass('bot-att');
    // No model in a bot's chat.
    expect(within(card).queryByText(/On m/)).toBeNull();
    expect(within(card).queryByRole('button', { name: 'Always allow' })).toBeNull();

    fireEvent.click(within(card).getByRole('checkbox'));
    fireEvent.click(within(card).getByRole('button', { name: 'Hand off' }));
    expect(onApprove).toHaveBeenCalledWith({ report_back: false });
    fireEvent.click(within(card).getByRole('button', { name: 'Decline' }));
    expect(onReject).toHaveBeenCalledOnce();
    expect(within(card).getByRole('button', { name: 'More ways to answer' })).toBeInTheDocument();
  });

  const view = (over: Partial<HandoffView>): HandoffView => ({
    id: 'h1', phase: 'working', task: 'NAND contract price drivers', workspaceName: 'Smoke test',
    steered: false, read: true, ...over,
  });

  it('draws a working thread as a row with its workspace and state, opening the thread', () => {
    const onOpen = vi.fn();
    inBot(<BotHandoffBlock views={[view({ onOpen, startedAt: Date.now() - 17_000 })]} />);
    const row = screen.getByRole('button', { name: 'NAND contract price drivers' });
    expect(row.closest('[data-handoff-member]')).toHaveTextContent(/Smoke test·working/);
    expect(screen.queryByText('Analyst')).toBeNull();
    fireEvent.click(row);
    expect(onOpen).toHaveBeenCalledOnce();
  });

  it('leads the second line with the thread\'s handle, in the data face', () => {
    const client = createTestQueryClient();
    client.setQueryData(queryKeys.threads.page('ws-1', 20), {
      threads: [{ thread_id: 't-nand', workspace_id: 'ws-1', title: null, handle: 'nand-contract-4821' }],
      total: 1, limit: 20, offset: 0,
    });
    inBot(<BotHandoffBlock views={[view({ phase: 'finished', startedAt: 0, finishedAt: 240_000, threadId: 't-nand', onOpen: vi.fn() })]} />, 'main', client);
    const row = screen.getByRole('button', { name: 'NAND contract price drivers' }).closest('[data-handoff-member]');
    expect(row).toHaveTextContent(/nand-contract-4821·Smoke test·done in 4m/);
    expect(screen.getByText('nand-contract-4821')).toHaveClass('bot-att-handle');
  });

  it('says how long a finished one took', () => {
    inBot(<BotHandoffBlock views={[view({ phase: 'finished', startedAt: 0, finishedAt: 240_000, onOpen: vi.fn() })]} />);
    expect(screen.getByText('done in 4m')).toBeInTheDocument();
  });
});
