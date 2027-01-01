/**
 * The one switch that draws a thread as a bot's chat (useBotChat), and what
 * it changes in the transcript: a bot's words sit in bubbles, every other
 * thread's stay prose.
 */
import React from 'react';
import { describe, expect, it, vi } from 'vitest';
import { act, render, renderHook, screen, waitFor } from '@testing-library/react';
import '@testing-library/jest-dom';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { queryKeys } from '@/lib/queryKeys';
import { TranscriptDisplayContext, DEFAULT_TRANSCRIPT_DISPLAY, useBotChatMode, type BotChatDisplay } from '@/lib/transcriptDisplay';
import { SubagentLane } from '../../chatView/SubagentLane';
import { AgentLaneContext } from '../../commands/threadCommandsContext';
import { ProjectedSegments } from '../../messageList/__tests__/projected';
import { useBotChat, useBotChatLookup } from '../useBotChat';
import { BotChatEmpty } from '../BotChatEmpty';
import { botsClient, makeBot } from './fixtures';

vi.mock('@/api/bots', () => ({ listBots: vi.fn(() => new Promise(() => {})) }));
vi.mock('../../Markdown', () => ({
  default: ({ content }: { content: string }) => <div data-testid="markdown-content">{content}</div>,
}));

function hook(client: QueryClient, threadId: string) {
  const wrapper = ({ children }: { children: React.ReactNode }) => (
    <QueryClientProvider client={client}>{children}</QueryClientProvider>
  );
  return renderHook(() => useBotChat(threadId), { wrapper }).result;
}

describe('useBotChat', () => {
  it("names the bot whose conversation the bots list says a thread is", () => {
    const result = hook(botsClient({ bots: [makeBot()] }), 't-bot');
    expect(result.current).toMatchObject({ botId: 'b1', name: 'Scout' });
  });

  it("finds the person's private chat with a workspace bot in the same list, with its workspace", () => {
    const sage = makeBot({
      bot_id: 'b-sage', name: 'Sage', thread_id: 't-sage',
      shared: { workspace_id: 'ws-desk', workspace_name: 'Desk', may_edit: false },
    });
    const result = hook(botsClient({ bots: [makeBot(), sage] }), 't-sage');
    expect(result.current).toMatchObject({ botId: 'b-sage', name: 'Sage', groupChat: null, bot: { shared: { workspace_name: 'Desk' } } });
  });

  it("knows a workspace bot's work for a group chat by the thread's own record, though no list holds it", () => {
    const sage = makeBot({
      bot_id: 'b-sage', name: 'Sage', thread_id: null,
      shared: { workspace_id: 'ws-acme', workspace_name: 'Acme', may_edit: false },
    });
    const client = botsClient({ bots: [sage] });
    const groupChat = { thread_id: 't-chat', title: 'Close', workspace_id: 'ws-acme', workspace_name: 'Acme' };
    client.setQueryData(queryKeys.threads.detail('t-work'), {
      thread_id: 't-work', title: 'Sage', bot_id: 'b-sage', bot_role: 'conversation', bot_chat: groupChat,
    });
    expect(hook(client, 't-work').current).toMatchObject({ botId: 'b-sage', name: 'Sage', groupChat, bot: { handle: sage.handle } });
  });

  it("reads the thread's own record before the bots list lands", () => {
    const client = botsClient();
    client.setQueryData(queryKeys.threads.detail('t-bot'), {
      thread_id: 't-bot', title: 'Scout', bot_id: 'b1', bot_role: 'conversation',
    });
    const result = hook(client, 't-bot');
    expect(result.current).toMatchObject({ botId: 'b1', bot: undefined, name: 'Scout' });
  });

  it('leaves a thread a bot handed work to as an ordinary thread', () => {
    const client = botsClient();
    client.setQueryData(queryKeys.threads.detail('t-work'), {
      thread_id: 't-work', title: 'Work', bot_id: 'b1', bot_role: 'work',
    });
    expect(hook(client, 't-work').current).toBeNull();
    expect(hook(botsClient({ bots: [makeBot()] }), 't-other').current).toBeNull();
  });

  it('is unsettled until the bots list or the record answers, so the sidebar can wait', async () => {
    const client = botsClient();
    const wrapper = ({ children }: { children: React.ReactNode }) => (
      <QueryClientProvider client={client}>{children}</QueryClientProvider>
    );
    const { result } = renderHook(() => useBotChatLookup('t-unknown'), { wrapper });
    expect(result.current).toEqual({ chat: null, settled: false });
    // An ordinary thread's record settles it as no bot's.
    act(() => { client.setQueryData(queryKeys.threads.detail('t-unknown'), { thread_id: 't-unknown', title: 'Plain' }); });
    await waitFor(() => expect(result.current).toEqual({ chat: null, settled: true }));
  });

  it('is settled at once for no thread and while the feature is off', () => {
    const wrapper = ({ children }: { children: React.ReactNode }) => (
      <QueryClientProvider client={botsClient({ on: false })}>{children}</QueryClientProvider>
    );
    expect(renderHook(() => useBotChatLookup('t-bot'), { wrapper }).result.current).toEqual({ chat: null, settled: true });
    expect(renderHook(() => useBotChatLookup(null), { wrapper }).result.current.settled).toBe(true);
  });

  it('is off for every thread while the feature is off', () => {
    expect(hook(botsClient({ on: false, bots: [makeBot()] }), 't-bot').current).toBeNull();
  });
});

describe('the transcript under the switch', () => {
  const BOT: BotChatDisplay = { sendsMessages: true, name: 'Kit' };
  const segments = (isSubagentView: boolean) => (
      <ProjectedSegments
        segments={[{ type: 'text', order: 0, content: 'Chips were up **2%**.\n\n| A | B |\n|---|---|\n| 1 | 2 |' }] as never}
        reasoningProcesses={{}}
        toolCallProcesses={{}}
        subagentTasks={{}}
        isStreaming={false}
        isSubagentView={isSubagentView}
      />
  );
  const draw = (bot: BotChatDisplay | null | undefined, lane?: string) => render(
    <QueryClientProvider client={new QueryClient()}>
      <TranscriptDisplayContext value={{ ...DEFAULT_TRANSCRIPT_DISPLAY, bot }}>
        {lane ? <SubagentLane lane={lane}>{segments(true)}</SubagentLane> : segments(false)}
      </TranscriptDisplayContext>
    </QueryClientProvider>,
  );

  it("puts a bot's words in a bubble that holds the Markdown", () => {
    const { container } = draw(BOT);
    const bubble = container.querySelector('[data-bot-bubble]');
    expect(bubble).not.toBeNull();
    expect(bubble).toContainElement(screen.getByTestId('markdown-content'));
  });

  it('keeps prose for every other thread, and for a subagent inside a bot chat', () => {
    expect(draw(undefined).container.querySelector('[data-bot-bubble]')).toBeNull();
    expect(draw(null).container.querySelector('[data-bot-bubble]')).toBeNull();
    expect(draw(BOT, 'task:sub-1').container.querySelector('[data-bot-bubble]')).toBeNull();
  });

  it("is decided once, by the subagent's lane: under it the display has no bot, and the lane is set", () => {
    const seen: Array<{ bot: boolean; lane: string }> = [];
    function Probe() {
      seen.push({ bot: useBotChatMode().bot, lane: React.useContext(AgentLaneContext) });
      return null;
    }
    render(
      <TranscriptDisplayContext value={{ ...DEFAULT_TRANSCRIPT_DISPLAY, bot: BOT }}>
        <Probe />
        <SubagentLane lane="task:sub-1"><Probe /></SubagentLane>
      </TranscriptDisplayContext>,
    );
    expect(seen).toEqual([{ bot: true, lane: 'main' }, { bot: false, lane: 'task:sub-1' }]);
  });
});

describe('BotChatEmpty', () => {
  it("introduces the bot by its name and the first line of what it does", () => {
    render(<BotChatEmpty name="Ada" description={'Covers semiconductors.\nMore detail.'} />);
    expect(screen.getByRole('heading', { name: 'Ada' })).toBeInTheDocument();
    expect(screen.getByText('Covers semiconductors.')).toBeInTheDocument();
    expect(screen.queryByText('More detail.')).toBeNull();
  });

  it('asks the person to just start when the bot has written nothing yet', () => {
    render(<BotChatEmpty name="Remy" description="" />);
    expect(screen.getByText("Just start. Remy works out what it's for from your first few messages.")).toBeInTheDocument();
    expect(screen.queryByText('Say hello, or ask Remy for something.')).toBeNull();
  });

  it('keeps the ordinary hint while the bot record is on its way', () => {
    render(<BotChatEmpty name="Remy" description={undefined} />);
    expect(screen.getByText('Say hello, or ask Remy for something.')).toBeInTheDocument();
  });

  it('holds the place blank until it has a name', () => {
    render(<BotChatEmpty name="" description="" />);
    expect(screen.getByTestId('bot-chat-empty')).toBeEmptyDOMElement();
  });
});
