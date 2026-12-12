/**
 * The links a thread lists: its starter first (holding the counts of any
 * messages with it), the threads it messaged, then the automations saved from
 * it, each once.
 */
import { describe, expect, it } from 'vitest';
import { linkedItemsOf, type LinkedThread } from '../linkedThreads';
import { trayContentsOf } from '../useTrayContents';

function row(threadId: string, over: Partial<LinkedThread> = {}): LinkedThread {
  return {
    threadId, workspaceId: null, title: null, workspaceName: null, home: false, senderKind: null, senderName: null,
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
});
