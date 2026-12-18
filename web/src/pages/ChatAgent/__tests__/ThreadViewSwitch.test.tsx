/**
 * A thread opened cold, its kind not yet read, draws the chat view at once,
 * as before group chats; the record saying it is a group chat swaps it.
 */
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { render, screen } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { queryKeys } from '@/lib/queryKeys';
import { ThreadViewSwitch } from '../ThreadViewSwitch';

let resolve: (thread: { thread_id: string; group_chat: boolean }) => void = () => {};
vi.mock('../utils/api', () => ({
  getThread: () => new Promise((done) => { resolve = done; }),
}));
const flags = vi.hoisted(() => ({ sharedOn: true }));
vi.mock('@/hooks/useSharedWorkspaces', () => ({ useSharedWorkspaces: () => ({ enabled: flags.sharedOn, data: [] }) }));
vi.mock('../components/groupChats/GroupChatView', () => ({ default: () => <div>group chat</div> }));

function open(openedAsGroupChat = false, client = new QueryClient({ defaultOptions: { queries: { retry: false } } })) {
  render(
    <QueryClientProvider client={client}>
      <ThreadViewSwitch
        threadId="t1"
        openedAsGroupChat={openedAsGroupChat}
        chatView={<div>chat view</div>}
        groupChat={{ workspaceId: 'w1', threadId: 't1', workspaceName: 'W', isActive: true, onBack: () => {} }}
      />
    </QueryClientProvider>,
  );
}

describe('ThreadViewSwitch', () => {
  beforeEach(() => {
    flags.sharedOn = true;
  });

  it('draws the chat view while the kind is read', () => {
    open();
    expect(screen.getByText('chat view')).toBeInTheDocument();
  });

  it('never draws the chat view for a thread opened as a group chat', async () => {
    open(true);
    expect(screen.queryByText('chat view')).toBeNull();
    expect(await screen.findByText('group chat')).toBeInTheDocument();
  });

  it('draws the group chat once the record says it is one', async () => {
    open();
    resolve({ thread_id: 't1', group_chat: true });
    expect(await screen.findByText('group chat')).toBeInTheDocument();
    expect(screen.queryByText('chat view')).toBeNull();
  });

  it('takes a group chat\'s record before the flags say there are group chats', async () => {
    // A link opened cold: the route read the record before the flags came.
    flags.sharedOn = false;
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    client.setQueryData(queryKeys.threads.detail('t1'), { thread_id: 't1', group_chat: true });
    open(false, client);
    expect(await screen.findByText('group chat')).toBeInTheDocument();
    expect(screen.queryByText('chat view')).toBeNull();
  });
});
