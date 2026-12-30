/**
 * What a chat view draws of a turn whose computer is away, from the wait it
 * knows of, the stream it runs and whose turn it is.
 */
import { describe, expect, it, vi } from 'vitest';
import { screen } from '@testing-library/react';

import { putComputerWait, type KnownWait } from '@/lib/threadLifecycle/computerWait';
import { createTestQueryClient, renderWithProviders } from '@/test/utils';

vi.mock('../ComputerWaitNotice', () => ({
  ComputerWaitNotice: ({ wait, began, mine, onStop }: { wait: KnownWait | null; began: boolean; mine: boolean; onStop: () => void }) => (
    <button onClick={onStop}>{[wait ? 'waits' : 'reconnects', began ? 'paused' : 'unsent', mine ? 'mine' : 'theirs'].join(' ')}</button>
  ),
}));
import { createLiveTranscript } from '../../../session/stream/liveMessages';
import { useComputerHold } from '../useComputerHold';

const ask = { id: 'u0', role: 'user', content: 'hi', turnIndex: 0 };
const reply = (segments: unknown[]) => ({ id: 'a0', role: 'assistant', contentSegments: segments, turnIndex: 0 });
const WAIT: KnownWait = {
  runId: 'r1', userId: 'u-1', computerId: 'c-1', computerName: 'studio', began: false, answersWithout: true, outage: false,
};
const members = (me: string) => ({ me: { userId: me, name: null } }) as never;

function draw({ wait, worked = false, isLoading = false, isLoadingHistory = false, computerAway = false, ...options }: {
  wait?: Partial<KnownWait>; worked?: boolean; isLoading?: boolean; isLoadingHistory?: boolean; computerAway?: boolean;
  shared?: never; othersTurn?: boolean; readOnly?: boolean;
}) {
  const queryClient = createTestQueryClient();
  if (wait) putComputerWait(queryClient, 'th', { ...WAIT, ...wait });
  const store = createLiveTranscript([ask, reply(worked ? [{ type: 'text', content: 'So far' }] : [])] as never, () => {});
  const chat = {
    liveMessages: store, isLoading, isLoadingHistory, turnStatus: { computerAway }, cancelComputerWait: vi.fn(), stopWorkflow: vi.fn(),
  };
  const Host = () => {
    const hold = useComputerHold({ threadId: 'th', workspaceId: 'ws', chat: chat as never, ...options });
    return <><p>{`holding:${hold.holding} awaits:${hold.awaitsComputer}`}</p>{hold.notice}</>;
  };
  renderWithProviders(<Host />, { queryClient });
  return { chat, state: screen.getByText(/^holding/).textContent, row: screen.queryByRole('button')?.textContent ?? null };
}

describe('useComputerHold', () => {
  it.each([
    ['nothing', {}, 'holding:false awaits:false', null],
    ['a stream that reconnects before its work', { isLoading: true, computerAway: true }, 'holding:true awaits:false', 'reconnects unsent mine'],
    ['one that reconnects mid-task', { isLoading: true, computerAway: true, worked: true }, 'holding:false awaits:false', 'reconnects paused mine'],
    ['a message that waits', { wait: {} }, 'holding:true awaits:true', 'waits unsent mine'],
    ['work that waits', { wait: { began: true }, worked: true }, 'holding:false awaits:true', 'waits paused mine'],
    // A server's own turn has no message on screen to tell by, but the wait says.
    ['a server\'s turn that waits unstarted', { wait: {}, worked: true }, 'holding:false awaits:true', 'waits unsent mine'],
    ['a message being added to a wait', { wait: {}, isLoading: true }, 'holding:true awaits:true', 'waits unsent mine'],
    // Until the thread loads again, nothing on screen says what came of it.
    ['a wait that ended', { wait: { ended: true as const } }, 'holding:true awaits:true', null],
    ['a thread still loading', { wait: {}, isLoadingHistory: true }, 'holding:true awaits:true', null],
  ])('draws %s', (_name, given, state, row) => {
    expect(draw(given)).toMatchObject({ state, row });
  });

  it.each([
    ['its sender', { wait: {}, shared: members('u-1') }, 'mine'],
    ['another member', { wait: {}, shared: members('u-2') }, 'theirs'],
    ['a member watching another\'s stream', { isLoading: true, computerAway: true, shared: members('u-2'), othersTurn: true }, 'theirs'],
    ['a reader', { wait: {}, readOnly: true }, 'theirs'],
  ])('leaves the choice to its sender, shown to %s', (_name, given, whose) => {
    expect(draw(given).row).toMatch(new RegExp(`${whose}$`));
  });

  it('stops the wait, or the stream that still tries', () => {
    const waits = draw({ wait: {} });
    screen.getByRole('button').click();
    expect(waits.chat.cancelComputerWait).toHaveBeenCalledWith(expect.objectContaining({ runId: 'r1' }));
    expect(waits.chat.stopWorkflow).not.toHaveBeenCalled();
  });
});
