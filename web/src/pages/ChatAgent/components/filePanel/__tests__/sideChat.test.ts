import { describe, expect, it, vi } from 'vitest';
import { QueryClient } from '@tanstack/react-query';
import { api } from '@/api/client';
import { getSideChatContext, startSideChat } from '../../../utils/api/threads';
import { queryKeys } from '@/lib/queryKeys';
import { SideChatSession, createSideChat, liveSideContext, rememberSideDraft, type SideDraft } from '../sideChat';

import { freshenStaged } from '../../../utils/attachmentUpload';

vi.mock('../../../utils/attachmentUpload', async (importOriginal) => ({
  ...await importOriginal<typeof import('../../../utils/attachmentUpload')>(),
  freshenStaged: vi.fn(),
  discardAttachment: vi.fn(),
}));

const opening = {
  workspaceId: 'workspace', parentId: 'parent', message: 'Why?',
  additionalContext: [{ type: 'skills', name: 'charts' }], attachmentMeta: null,
  liveContext: 'partial reply', options: {},
};

it('quotes the running question and partial reply even with messages waiting behind them', () => {
  const exchange = [
    { role: 'user', content: 'Analyze the quarter' },
    { role: 'assistant', content: 'Revenue grew' },
  ];
  const waiting = [
    { role: 'user', content: 'A steer', steering: true, steerAccepted: true },
    { role: 'user', content: 'Parked', queued: true },
    { role: 'user', content: 'Refused', unadmitted: true },
    { role: 'assistant', content: 'An error', unadmitted: true },
  ];
  expect(liveSideContext([...exchange, ...waiting])).toBe(liveSideContext(exchange));
  expect(liveSideContext(exchange)).toContain('Revenue grew');
  expect(liveSideContext(waiting)).toBeNull();
});

describe('side chat session', () => {
  it('releases both actions if authentication never returns after cancellation', async () => {
    const deadline = new AbortController();
    const timeout = vi.spyOn(AbortSignal, 'timeout').mockReturnValue(deadline.signal);
    const stalled = vi.spyOn(api, 'post').mockImplementation(() => new Promise(() => {}));
    try {
      const side = new SideChatSession(opening);
      const creating = side.open(startSideChat);
      const context = getSideChatContext('parent', 'aside', null, deadline.signal, []);
      deadline.abort(new DOMException('Timed out', 'TimeoutError'));
      await expect(creating).rejects.toMatchObject({ name: 'TimeoutError' });
      await expect(context).rejects.toMatchObject({ name: 'TimeoutError' });
      expect(side.initialMessage).toBe(opening.message);
      expect(await side.open(async () => 'recovered')).toBe('recovered');
    } finally {
      stalled.mockRestore();
      timeout.mockRestore();
    }
  });

  it('re-stages an expired opener once across remounts and keeps the replacement on retry', async () => {
    const file = new File(['data'], 'data.txt');
    const meta = { file, name: file.name, type: file.type, size: file.size, readyAt: 0 };
    const side = new SideChatSession({
      ...opening, message: '', attachmentMeta: [meta],
      additionalContext: [{ type: 'file', attachment_id: 'old' }],
    });
    const send = vi.fn().mockResolvedValue(undefined);
    const fresh = { ...meta, readyAt: Date.now() };
    vi.mocked(freshenStaged).mockResolvedValueOnce(null).mockResolvedValueOnce({
      contexts: [{ type: 'file', attachment_id: 'new' }], meta: [fresh],
      restaged: new Map([['old', { attachmentId: 'new', readyAt: fresh.readyAt }]]),
    });
    await side.send(send, 'Read it');
    expect(send).not.toHaveBeenCalled();
    expect(side.draft).toBe('Read it');
    expect(side.upload).toBe('failed');
    await Promise.all([side.send(send, 'Read it', () => false), side.send(send, 'Read it')]);
    expect(send).toHaveBeenCalledTimes(1);
    expect(send.mock.calls[0][1][0].attachment_id).toBe('new');
    expect(send.mock.calls[0][2]).toEqual([fresh]);
    await side.send(send, 'Read it');
    expect(send.mock.calls[1]).toEqual(send.mock.calls[0]);
    expect(freshenStaged).toHaveBeenCalledTimes(2);
  });

  it('releases a stalled upload across mounts and lets the reader retry the opener', async () => {
    vi.useFakeTimers();
    try {
      const file = new File(['data'], 'data.txt');
      const meta = { file, name: file.name, type: file.type, size: file.size, readyAt: 0 };
      const side = new SideChatSession({ ...opening, attachmentMeta: [meta],
        additionalContext: [{ type: 'file', attachment_id: 'old' }] });
      const real = await vi.importActual<typeof import('../../../utils/attachmentUpload')>('../../../utils/attachmentUpload');
      const stalled = vi.spyOn(api, 'post').mockImplementationOnce(() => new Promise(() => {}));
      vi.mocked(freshenStaged).mockImplementationOnce(real.freshenStaged).mockResolvedValueOnce({
        contexts: [{ type: 'file', attachment_id: 'fresh' }], meta: [], restaged: new Map(),
      });
      const send = vi.fn();
      const pending = side.send(send, opening.message);
      const remount = side.send(send, opening.message);
      expect(side.upload).toBe('pending');
      await vi.advanceTimersByTimeAsync(120_000);
      await Promise.all([pending, remount]);
      expect(stalled).toHaveBeenCalledTimes(1);
      expect(side.upload).toBe('failed');
      expect(side.draft).toBe(opening.message);
      expect(send).not.toHaveBeenCalled();
      await side.send(send, opening.message);
      expect(send.mock.calls[0][1][0].attachment_id).toBe('fresh');
    } finally {
      vi.restoreAllMocks();
      vi.useRealTimers();
    }
  });

  it('keeps a restaged manual opener for the next pane after closing', async () => {
    const file = new File(['data'], 'data.txt');
    const meta = { file, name: file.name, type: file.type, size: file.size, readyAt: 0 };
    const side = new SideChatSession({ ...opening, message: '', attachmentMeta: [meta] });
    const closed = vi.fn();
    const reopened = vi.fn();
    const fresh = { ...meta, readyAt: Date.now() };
    vi.mocked(freshenStaged).mockResolvedValueOnce({
      contexts: [{ type: 'file', attachment_id: 'new' }], meta: [fresh], restaged: new Map(),
    });
    let attached = true;
    await side.open(async () => 'id');
    const pending = side.send(closed, 'Read it', () => attached);
    attached = false;
    await pending;
    expect(closed).not.toHaveBeenCalled();
    side.attach(reopened);
    await Promise.resolve();
    expect(reopened).toHaveBeenCalledTimes(1);
    expect(reopened.mock.calls[0][2]).toEqual([fresh]);
  });

  it('keeps an upload failure separate from typing during restaging across a remount', async () => {
    const file = new File(['data'], 'data.txt');
    const meta = { file, name: file.name, type: file.type, size: file.size, readyAt: 0 };
    const side = new SideChatSession({ ...opening, attachmentMeta: [meta] });
    const send = vi.fn().mockResolvedValue(undefined);
    await side.open(async () => 'id');
    vi.mocked(freshenStaged).mockResolvedValueOnce(null).mockResolvedValueOnce({
      contexts: [], meta: [{ ...meta, readyAt: Date.now() }], restaged: new Map(),
    });
    const pending = side.send(send, opening.message);
    side.saveDraft('Next');
    await pending;
    side.attach(send);
    await Promise.resolve();
    expect(send).not.toHaveBeenCalled();
    expect(side.upload).toBe('failed');
    expect(side.initialMessage).toBe(opening.message);
    expect(side.draft).toBe('Next');
    await side.send(send, side.initialMessage);
    expect(send.mock.calls[0][0]).toBe(opening.message);
    side.accepted(send.mock.calls[0][4].requestKey);
    expect(side.draft).toBe('Next');
  });

  it('does not resend a refused opener over the next draft on remount', async () => {
    const side = new SideChatSession(opening);
    const send = vi.fn().mockResolvedValue(undefined);
    await side.open(async () => 'id');
    await side.send(send, 'Why?');
    side.saveDraft('Next');
    expect(side.refused(send.mock.calls[0][4].requestKey)).toBe(true);
    side.attach(send);
    await Promise.resolve();
    expect(side.draft).toBe('Next');
    expect(send).toHaveBeenCalledTimes(1);
    expect(side.retryMessage).toBe('Why?');
    await side.send(send, side.retryMessage, () => true, true);
    expect(send.mock.calls[1]).toEqual(send.mock.calls[0]);
    expect(side.retryMessage).toBe('');
    side.accepted(send.mock.calls[1][4].requestKey);
    expect(side.draft).toBe('Next');
  });

  it('ignores a late acceptance for a different follow-up', async () => {
    const side = new SideChatSession({ threadId: 'id', workspaceId: 'workspace' });
    const send = vi.fn().mockResolvedValue(undefined);
    await side.send(send, 'First');
    await side.send(send, 'Second');
    side.accepted(send.mock.calls[0][4].requestKey);
    expect(side.draft).toBe('Second');
    await side.send(send, side.draft);
    expect(send.mock.calls[2][4].requestKey).toBe(send.mock.calls[1][4].requestKey);
  });

  it('shares creation, retains an unsent opener, and reuses its key until accepted', async () => {
    const side = new SideChatSession(opening);
    const create = vi.fn(async () => 'id');
    let finish!: () => void;
    const pending = new Promise<void>((resolve) => { finish = resolve; });
    const send = vi.fn<Parameters<typeof side.send>[0]>().mockResolvedValue(undefined).mockReturnValueOnce(pending);
    expect(await Promise.all([side.open(create), side.open(create)])).toEqual(['id', 'id']);
    const detach = side.attach(send);
    detach();
    await side.open(create);
    expect(send).not.toHaveBeenCalled();
    const release = side.attach(send);
    await side.open(create);
    release();
    expect(send).toHaveBeenCalledTimes(1);
    expect(send.mock.calls[0][1]).toEqual([...opening.additionalContext, { type: 'directive', content: 'partial reply' }]);
    const key = send.mock.calls[0][4]?.requestKey;
    expect(key).toBeTruthy();
    side.attach(send);
    await side.open(create);
    expect(send).toHaveBeenCalledTimes(1);
    finish();
    await pending;
    expect(side.draft).toBe(opening.message);
    await side.send(send, side.draft);
    expect(send.mock.calls[1][4]?.requestKey).toEqual(key);
    side.accepted(send.mock.calls.at(-1)![4]!.requestKey!);
    side.attach(send);
    await side.open(create);
    expect(send).toHaveBeenCalledTimes(2);
    expect(create).toHaveBeenCalledTimes(1);
    expect(side.mode).toBe('resume');
    expect(side.initialMessage).toBe('');
    await side.send(send, 'More?');
    expect(send.mock.calls[2][1]).toBeNull();
    const followUpKey = send.mock.calls[2][4]?.requestKey;
    expect(followUpKey).toBeTruthy();
    expect(side.draft).toBe('More?');
    await side.send(send, side.draft);
    expect(send.mock.calls[3][4]?.requestKey).toBe(followUpKey);
    side.saveDraft('Another question');
    side.accepted(send.mock.calls.at(-1)![4]!.requestKey!);
    expect(side.draft).toBe('Another question');
  });

  it.each([true, false])('keeps typing in a cleared pane separate from its hidden send (accepted: %s)', async (accepted) => {
    const side = new SideChatSession({ threadId: 'id', workspaceId: 'workspace' });
    const send = vi.fn().mockResolvedValue(undefined);
    await side.send(send, 'Pending');
    const key = send.mock.calls[0][4].requestKey;
    side.saveDraft('New', true);
    side.saveDraft('New draft');
    if (accepted) side.accepted(key);
    else expect(side.refused(key)).toBe(true);
    expect(side.draft).toBe(accepted ? 'New draft' : 'New draft\n\nPending');
  });

  it.each([true, false])('keeps a late Stop return separate from a follow-up (accepted: %s)', async (accepted) => {
    for (const edit of [undefined, 'Edited note', '']) {
      const side = new SideChatSession({ threadId: 'id', workspaceId: 'workspace' });
      const send = vi.fn().mockResolvedValue(undefined);
      await side.send(send, 'Follow-up');
      const key = send.mock.calls[0][4].requestKey;
      side.returnSteering('Unread');
      if (edit !== undefined) side.saveDraft(edit);
      const note = edit ?? 'Unread';
      expect(side.draft).toBe(note);
      expect(side.hasDraft).toBe(true);
      if (accepted) side.accepted(key);
      else expect(side.refused(key)).toBe(true);
      expect(side.draft).toBe(accepted ? note : [note, 'Follow-up'].filter(Boolean).join('\n\n'));
      expect(side.refused(key)).toBe(false);
    }
  });

  it('clears the restored follow-up on late acceptance and keeps newly typed text', async () => {
    const side = new SideChatSession({ threadId: 'id', workspaceId: 'workspace' });
    const send = vi.fn().mockResolvedValue(undefined);
    await side.send(send, 'More?');
    const seen = [side.draft];
    const unsubscribe = side.subscribe(() => seen.push(side.draft));
    side.accepted(send.mock.calls.at(-1)![4]!.requestKey!);
    expect(seen).toEqual(['More?', '']);
    unsubscribe();

    await side.send(send, 'More?');
    side.saveDraft('More?');
    side.accepted(send.mock.calls.at(-1)![4]!.requestKey!);
    expect(side.draft).toBe('More?');
    expect(seen).toHaveLength(2);
  });

  it('returns a refused opener for editing and never overwrites a newer draft', async () => {
    const side = new SideChatSession(opening);
    const send = vi.fn().mockResolvedValue(undefined);
    await side.open(async () => 'id');
    await side.send(send, opening.message);
    expect(side.refused(send.mock.calls[0][4].requestKey)).toBe(true);
    expect(side.draft).toBe(opening.message);
    side.attach(send);
    await side.open(async () => 'id');
    expect(send).toHaveBeenCalledTimes(1);
    await side.send(send, 'Revised');
    expect(send.mock.calls[1][1]).toContainEqual(opening.additionalContext[0]);
    side.accepted(send.mock.calls.at(-1)![4]!.requestKey!);
    await side.send(send, 'Follow-up');
    side.saveDraft('New text');
    expect(side.refused(send.mock.calls[2][4].requestKey)).toBe(false);
    expect(side.draft).toBe('New text');
  });

  it('keeps an attachment-only opener through close until the first question is accepted', async () => {
    const client = new QueryClient();
    const { parentId } = opening;
    const drafts = () => client.getQueryData<SideDraft[]>(queryKeys.threads.sideDrafts(parentId)) ?? [];
    const blank = { ...opening, message: '', additionalContext: null };
    rememberSideDraft(client, parentId, createSideChat(blank, 'Side chat'));
    expect(drafts()).toHaveLength(0);

    const attachmentMeta = [{ name: 'report.txt', type: 'text/plain', size: 5 }];
    const additionalContext = [{ type: 'file', attachment_id: 'staged' }];
    const tab = createSideChat({ ...blank, attachmentMeta, additionalContext }, 'Side chat');
    rememberSideDraft(client, parentId, tab);
    const restored = drafts()[0].sideChat;
    const send = vi.fn().mockResolvedValue(undefined);
    await restored.send(send, 'Read this');
    expect(send.mock.calls[0][1]).toContainEqual(additionalContext[0]);
    expect(send.mock.calls[0][2]).toEqual(attachmentMeta);
    restored.accepted(send.mock.calls[0][4].requestKey);
    rememberSideDraft(client, parentId, tab);
    expect(drafts()).toHaveLength(0);
    expect(new SideChatSession({ ...opening, message: '' }).hasDraft).toBe(true);
    client.clear();
  });

  it.each(['untouched', 'edited', 'removed file'])('resends a stopped opener with its original key only when unchanged: %s', async (change) => {
    const side = new SideChatSession({ ...opening,
      additionalContext: [{ type: 'file', attachment_id: 'staged' }],
      attachmentMeta: [{ name: 'report.txt', type: 'text/plain', size: 5 }],
    });
    const send = vi.fn().mockResolvedValue(undefined);
    await side.send(send, opening.message);
    const key = send.mock.calls[0][4].requestKey;
    side.stopOpening();
    if (change === 'edited') side.saveDraft('Edited');
    if (change === 'removed file') side.removeOpeningFile(0);
    await side.send(send, side.draft);
    expect(send.mock.calls[1][4].requestKey === key).toBe(change === 'untouched');
    side.accepted(key);
    expect(side.mode).toBe(change === 'untouched' ? 'resume' : 'new');
  });

  it('loads history only in the new reader on late acceptance after Stop', async () => {
    const side = new SideChatSession(opening);
    const send = vi.fn().mockResolvedValue(undefined);
    const owner = Symbol(), reopened = Symbol();
    await side.send(send, opening.message);
    side.stopOpening();
    expect(side.modeFor(reopened)).toBe('new');
    const modes: string[] = [];
    const unsubscribe = side.subscribe(() => modes.push(side.modeFor(reopened)));
    side.accepted(send.mock.calls[0][4].requestKey, owner);
    unsubscribe();
    expect(modes).toEqual(['resume']);
    expect(side.modeFor(owner)).toBe('new');
  });

  it('keeps a stopped opener as a manual draft across remount', async () => {
    const side = new SideChatSession(opening);
    await side.open(async () => 'id');
    const send = vi.fn().mockResolvedValue(undefined);
    side.attach(send);
    await Promise.resolve();
    side.stopOpening();
    side.attach(send);
    await Promise.resolve();
    expect(send).toHaveBeenCalledTimes(1);
    expect(side.draft).toBe(opening.message);
  });

  it.each([false, true])('clears only an untouched stopped opener on late acceptance (edited: %s)', async (edited) => {
    const side = new SideChatSession(opening);
    const send = vi.fn().mockResolvedValue(undefined);
    await side.send(send, opening.message);
    side.stopOpening();
    expect(side.draft).toBe(opening.message);
    if (edited) side.saveDraft('New question');
    side.accepted(send.mock.calls[0][4].requestKey);
    expect(side.draft).toBe(edited ? 'New question' : '');
  });

  it('retries failed creation and waits for a question in a blank tab', async () => {
    const side = new SideChatSession({ ...opening, message: '' });
    const create = vi.fn(async () => 'id').mockRejectedValueOnce(new Error('offline'));
    await expect(side.open(create)).rejects.toThrow('offline');
    const send = vi.fn().mockResolvedValue(undefined);
    await side.open(create);
    side.attach(send);
    await side.open(create);
    expect(send).not.toHaveBeenCalled();
    await side.send(send, 'First question');
    expect(send.mock.calls[0][0]).toBe('First question');
    expect(create).toHaveBeenCalledTimes(2);
    expect(create.mock.calls[1]).toEqual(create.mock.calls[0]);
    expect(create).toHaveBeenCalledWith(opening.parentId, expect.any(String));
  });
});
