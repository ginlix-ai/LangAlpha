/**
 * The links a thread lists: its starter first (holding the counts of any
 * messages with it), the threads it messaged, then the automations saved from
 * it, each once.
 */
import { describe, expect, it } from 'vitest';
import type { ChatMessage } from '@/types/chat';
import { makeBot } from '../../bots/__tests__/fixtures';
import { linkedItemsOf, linkedThreadFallback, linkedThreadsEqual, linkedThreadsOf, linkedTitle, starterName, type LinkedThread } from '../linkedThreads';
import { trayContentsOf } from '../useTrayContents';

function row(threadId: string, over: Partial<LinkedThread> = {}): LinkedThread {
  return {
    threadId, workspaceId: null, title: null, workspaceName: null, home: false, senderKind: null, senderName: null,
    bot: null,
    sent: 1, received: 0, ...over,
  };
}

describe('linkedItemsOf', () => {
  it('lists the starter once, with its message counts, then the messaged and the saved', () => {
    const starter = row('home-1', { title: 'Plan the quarter', sent: 1, received: 2 });
    const items = linkedItemsOf({
      ownId: 't1',
      origin: { type: 'agent', id: 'home-1' },
      linked: [starter, row('peer-1')],
      saved: [{ automation_id: 'au-1', name: 'Brief' }],
    });
    expect(items.map((item) => item.kind)).toEqual(['startedBy', 'messaged', 'reports']);
    expect(items[0]).toMatchObject({ threadId: 'home-1', title: 'Plan the quarter', chief: true, exchange: starter });
  });

  it('names a bot that handed the work off by its name, and the Chief of Staff for any other hand-off', () => {
    const t = (key: string) => key;
    const handOff = { ownId: 't1', origin: { type: 'agent', id: 'ada-chat', agent: 'chief_of_staff' } as const, linked: [], saved: [] };
    const look = { kind: 'photo', url: 'https://example.com/ada.png' };
    const bots = [makeBot({ bot_id: 'b-ada', name: 'Ada', handle: 'ada', thread_id: 'ada-chat', settings: { avatar: look } })];
    const [fromAda] = linkedItemsOf({ ...handOff, bots });
    const [fromChief] = linkedItemsOf(handOff);
    if (fromAda.kind !== 'startedBy' || fromChief.kind !== 'startedBy') throw new Error('no starter');
    expect(fromAda.bot).toEqual({ name: 'Ada', handle: 'ada', look });
    expect(starterName(fromAda, t)).toBe('Ada');
    expect(linkedThreadFallback(fromAda, t)).toBe('Ada');
    expect(fromChief).not.toHaveProperty('bot');
    expect(starterName(fromChief, t)).toBe('agents.chiefOfStaff');
    const [fromCli] = linkedItemsOf({ ...handOff, origin: { ...handOff.origin, agent: 'cli' } });
    if (fromCli.kind !== 'startedBy') throw new Error('no starter');
    expect(starterName(fromCli, t)).toBeNull();
  });

  it('lists an automation that started the thread once, as its starter', () => {
    const items = linkedItemsOf({
      ownId: 't1',
      origin: { type: 'automation', id: 'au-1', name: 'Brief' },
      linked: [],
      saved: [{ automation_id: 'au-1', name: 'Brief' }, { automation_id: 'au-2', name: 'Other' }],
    });
    expect(items).toEqual([
      { kind: 'startedByAutomation', automationId: 'au-1', name: 'Brief' },
      { kind: 'reports', automationId: 'au-2', name: 'Other' },
    ]);
  });

  it('is empty for a thread tied to nothing, and a tray holding only links is not empty', () => {
    expect(linkedItemsOf({ ownId: 't1', origin: undefined, linked: [], saved: [] })).toEqual([]);
    const work = { watch: null, wakeups: null, commands: null, tasks: null, analysts: null, reportBack: null };
    expect(trayContentsOf({ ...work, linked: null }, null)).toBeNull();
    const linked = linkedItemsOf({ ownId: 't1', origin: undefined, linked: [row('peer-1')], saved: [] });
    expect(trayContentsOf({ ...work, linked }, null)?.linked).toBe(linked);
  });

  it("names a bot's conversation by the bot, from its messages or, for older ones, the bots list", () => {
    const look = { kind: 'photo', url: 'https://example.com/otto.png' };
    const bots = [makeBot({ bot_id: 'b-otto', name: 'Otto', handle: 'otto', thread_id: 'otto-chat', settings: { avatar: look } })];
    const named = row('otto-chat', { title: 'Chat', bot: { botId: 'b-otto', name: 'Otto', handle: 'otto' } });
    const [fromMessage] = linkedItemsOf({ ownId: 't1', origin: undefined, linked: [named], saved: [], bots });
    expect(fromMessage).toMatchObject({ kind: 'messaged', bot: { name: 'Otto', handle: 'otto', look } });
    expect(linkedTitle(fromMessage)).toBe('Otto');
    const [fromList] = linkedItemsOf({ ownId: 't1', origin: undefined, linked: [row('otto-chat', { title: 'Chat' })], saved: [], bots });
    expect(linkedTitle(fromList)).toBe('Otto');
    const [other] = linkedItemsOf({ ownId: 't1', origin: undefined, linked: [row('peer-1', { title: 'Q3 model' })], saved: [], bots });
    expect(other).not.toHaveProperty('bot');
    expect(linkedTitle(other)).toBe('Q3 model');
  });

  it('names a bot that handed the work off as a message saved it while the list is not in, and as the list has it once it is', () => {
    const t = (key: string) => key;
    const exchange = row('ada-chat', { received: 1, bot: { botId: 'b-ada', name: 'Ada', handle: 'ada' } });
    const handOff = { ownId: 't1', origin: { type: 'agent', id: 'ada-chat', agent: 'chief_of_staff' } as const, linked: [exchange], saved: [] };
    const [cold] = linkedItemsOf(handOff);
    if (cold.kind !== 'startedBy') throw new Error('no starter');
    expect(cold.bot).toEqual({ name: 'Ada', handle: 'ada', look: undefined });
    expect(starterName(cold, t)).toBe('Ada');
    const bots = [makeBot({ bot_id: 'b-ada', name: 'Nova', handle: 'nova', thread_id: 'ada-chat' })];
    const [renamed] = linkedItemsOf({ ...handOff, bots });
    if (renamed.kind !== 'startedBy') throw new Error('no starter');
    expect(renamed.bot).toMatchObject({ name: 'Nova', handle: 'nova' });
    // A bot since deleted left a Chief of Staff conversation: its work names
    // that starter, as it did before the bot was made.
    const [deleted] = linkedItemsOf({ ...handOff, bots: [] });
    if (deleted.kind !== 'startedBy') throw new Error('no starter');
    expect(deleted).not.toHaveProperty('bot');
    expect(starterName(deleted, t)).toBe('agents.chiefOfStaff');
  });

  it('names a renamed bot by the name the list has now, not the one its messages saved', () => {
    const bots = [makeBot({ bot_id: 'b-otto', name: 'Nova', handle: 'nova', thread_id: 'otto-chat' })];
    const saved = row('otto-chat', { bot: { botId: 'b-otto', name: 'Otto', handle: 'otto' } });
    const [item] = linkedItemsOf({ ownId: 't1', origin: undefined, linked: [saved], saved: [], bots });
    expect(item).toMatchObject({ kind: 'messaged', bot: { name: 'Nova', handle: 'nova' } });
    const [gone] = linkedItemsOf({ ownId: 't1', origin: undefined, linked: [saved], saved: [], bots: [] });
    expect(gone).toMatchObject({ kind: 'messaged', bot: { name: 'Otto', handle: 'otto' } });
  });
});

describe('linkedThreadsOf', () => {
  it('keeps the bot a message to or from a thread named', () => {
    const messages = [
      {
        id: 'u1', role: 'user', content: '', contentType: 'text', timestamp: new Date(0), isStreaming: false,
        provenance: {
          kind: 'agent_message', threadId: 'rio-chat', workspaceId: null, workspaceName: null, senderKind: 'home',
          senderName: null, messageId: 'm-1', text: 'hi', senderBot: { botId: 'b-rio', name: 'Rio', handle: 'rio' },
        },
      },
      {
        id: 'a1', role: 'assistant', contentSegments: [], reasoningProcesses: {}, timestamp: new Date(0), isStreaming: false,
        toolCallProcesses: {
          tc1: {
            toolName: 'message_agent', toolCall: { id: 'tc1', args: { target: '@otto', text: 'hi' } },
            toolCallResult: { content: 'Sent.', artifact: { status: 'sent', thread_id: 'otto-chat', bot: { bot_id: 'b-otto', name: 'Otto', handle: 'otto' } } },
          },
        },
      },
    ] as unknown as ChatMessage[];
    expect(linkedThreadsOf(messages).map(({ threadId, bot }) => ({ threadId, bot }))).toEqual([
      { threadId: 'rio-chat', bot: { botId: 'b-rio', name: 'Rio', handle: 'rio' } },
      { threadId: 'otto-chat', bot: { botId: 'b-otto', name: 'Otto', handle: 'otto' } },
    ]);
  });
});

describe('linkedThreadsEqual', () => {
  it('compares the bot by its fields, not its identity', () => {
    const bot = () => ({ botId: 'b-rio', name: 'Rio', handle: 'rio' });
    expect(linkedThreadsEqual([row('rio-chat', { bot: bot() })], [row('rio-chat', { bot: bot() })])).toBe(true);
    expect(linkedThreadsEqual([row('rio-chat', { bot: bot() })], [row('rio-chat', { bot: { ...bot(), name: 'Nova' } })])).toBe(false);
    expect(linkedThreadsEqual([row('rio-chat', { bot: bot() })], [row('rio-chat')])).toBe(false);
  });
});
