// @vitest-environment node
import { describe, it, expect } from 'vitest';

import { createRequestKeyTracker, sendFingerprint } from '../requestKey';

describe('createRequestKeyTracker', () => {
  it('waits only for sends sharing this side chat and releases Add after a refusal', async () => {
    const tracker = createRequestKeyTracker();
    const first = tracker.take('first', { sideIds: ['one'] });
    const controller = new AbortController();
    expect(tracker.pendingShare('two', controller.signal)).toBeUndefined();
    const waiting = tracker.pendingShare('one', new AbortController().signal);
    expect(waiting).toBeDefined();
    tracker.settle(first, 'handedOff');
    const cancelled = tracker.pendingShare('one', controller.signal);
    controller.abort();
    await expect(cancelled).rejects.toMatchObject({ name: 'AbortError' });
    tracker.settle(first, { refused: 'Quota' });
    await expect(waiting).resolves.toBeUndefined();
    expect(tracker.pendingShare('one', new AbortController().signal)).toBeUndefined();
  });

  it('repeats a bookmark read if a send starts and settles while the read is queued', async () => {
    const tracker = createRequestKeyTracker();
    let value = 'old';
    const read = tracker.readShare('one', new AbortController().signal, async () => value, async () => new Set<string>());
    const key = tracker.take('send', { sideIds: ['one'], onAccepted: () => { value = 'new'; } });
    tracker.settle(key, 'accepted');
    await expect(read).resolves.toBe('new');
  });

  it('holds Add through a lost response until the stream confirms delivery', async () => {
    const tracker = createRequestKeyTracker();
    let value = 'old';
    const key = tracker.take('steer', { sideIds: ['one'], onAccepted: () => { value = 'new'; } });
    tracker.settle(key, { refused: null, awaitingDelivery: true });
    tracker.take('unrelated');
    let finish!: (keys: Set<string>) => void;
    const read = tracker.readShare('one', new AbortController().signal, async () => value,
      () => new Promise<Set<string>>((resolve) => { finish = resolve; }));
    tracker.delivered(key);
    finish(new Set([key]));
    await expect(read).resolves.toBe('new');
  });

  it.each([true, false])('reconciles a lost steering response during Add (missing: %s)', async (missing) => {
    const tracker = createRequestKeyTracker();
    let accepted = 0;
    const key = tracker.take('steer', { sideIds: ['one'], onAccepted: () => { accepted++; } });
    const read = () => tracker.readShare('one', new AbortController().signal, async () => accepted, async (keys) => {
      expect(keys).toEqual([key]);
      return new Set(missing ? keys : []);
    });
    const pending = read();
    tracker.settle(key, { refused: null, awaitingDelivery: true });
    tracker.take('unrelated');
    await expect(pending).resolves.toBe(missing ? 0 : 1);
    await expect(read()).resolves.toBe(missing ? 0 : 1);
    if (missing) {
      expect(tracker.queuedShares.has(key)).toBe(false);
      expect(tracker.isSharing(key)).toBe(true);
      expect(tracker.isSharing('ordinary')).toBe(false);
    }
  });

  it('keeps identical quotes from different side-chat selections on distinct keys', () => {
    const tracker = createRequestKeyTracker();
    const key = (sideId: string, bookmark: string) => tracker.take(sendFingerprint('t', 'same quote', null, {
      text: 'same quote', commands: [], files: [], mentions: [{
        kind: 'chip', source: 'side-chat', parentId: 't', sideId, bookmark, throughTurn: 1,
        label: 'Aside', snippet: 'same quote', after: null,
      }],
    }), { alongside: true });
    const first = key('one', 'a');
    expect(key('two', 'a')).not.toBe(first);
    expect(key('one', 'b')).not.toBe(first);
    expect(key('one', 'a')).toBe(first);
  });

  it('acknowledges a side chat attachment only once and only on acceptance', () => {
    const tracker = createRequestKeyTracker();
    let receipts = 0;
    const onAccepted = () => { receipts++; };
    const refused = tracker.take('send|t1|one', { onAccepted });
    tracker.settle(refused, { refused: 'busy' });
    const dropped = tracker.take('send|t1|two', { onAccepted });
    tracker.settle(dropped, 'dropped');
    const waiting = tracker.take('send|t1|three', { onAccepted });
    tracker.settle(waiting, 'handedOff');
    expect(receipts).toBe(0);
    tracker.take('send|t1|three', { key: waiting });
    tracker.settle(waiting, 'accepted');
    tracker.settle(waiting, 'accepted');
    expect(receipts).toBe(1);
  });

  it('reuses the pending key for an identical fingerprint (retransmit)', () => {
    const tracker = createRequestKeyTracker();
    const first = tracker.take('send|t1|hello');
    expect(tracker.take('send|t1|hello')).toBe(first);
  });

  it('mints a fresh key when the fingerprint changes, replacing the pending one', () => {
    const tracker = createRequestKeyTracker();
    const first = tracker.take('send|t1|hello');
    const second = tracker.take('send|t1|goodbye');
    expect(second).not.toBe(first);
    // The original fingerprint no longer matches the pending slot either.
    expect(tracker.take('send|t1|hello')).not.toBe(first);
  });

  it('mints a fresh key for the same fingerprint once its send is spent (send accepted)', () => {
    const tracker = createRequestKeyTracker();
    const first = tracker.take('send|t1|hello');
    tracker.spend(first);
    expect(tracker.take('send|t1|hello')).not.toBe(first);
  });

  it('spends the pending key only for the send a run delivered', () => {
    const tracker = createRequestKeyTracker();
    const earlier = tracker.take('send|t1|hello');
    tracker.spend(earlier);
    const pending = tracker.take('send|t1|hello');
    // An earlier send of the same text was delivered: this one may still be
    // retransmitted.
    tracker.spend(earlier);
    expect(tracker.take('send|t1|hello')).toBe(pending);
    tracker.spend(pending);
    expect(tracker.take('send|t1|hello')).not.toBe(pending);
  });

  it('spends the key on an accepted settle, and keeps it on any other', () => {
    const tracker = createRequestKeyTracker();
    const refused = tracker.take('send|t1|hello');
    tracker.settle(refused, { refused: 'No credits left.' });
    expect(tracker.take('send|t1|hello')).toBe(refused);
    tracker.settle(refused, 'dropped');
    expect(tracker.take('send|t1|hello')).toBe(refused);
    tracker.settle(refused, 'accepted');
    expect(tracker.take('send|t1|hello')).not.toBe(refused);
  });

  it('keeps a steer\'s pending key while another steer goes out alongside it', () => {
    const tracker = createRequestKeyTracker();
    const first = tracker.take('send|t1|hello', { alongside: true });
    const other = tracker.take('send|t1|goodbye', { alongside: true });
    tracker.spend(other);
    expect(tracker.take('send|t1|hello', { alongside: true })).toBe(first);
    // A send that does not go out alongside the others drops their keys.
    tracker.take('retry|t1');
    expect(tracker.take('send|t1|hello', { alongside: true })).not.toBe(first);
  });

  it('returns UUID-shaped keys', () => {
    const tracker = createRequestKeyTracker();
    expect(tracker.take('x')).toMatch(
      /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/,
    );
  });
});

describe('the comments a request carries', () => {
  const ids = (...list: string[]) => ({ ids: list, reading: 'chat' as const });
  function watched() {
    const tracker = createRequestKeyTracker();
    const heard: [string[], unknown][] = [];
    tracker.watchComments((comments, outcome) => {
      heard.push(['ids' in comments ? [...comments.ids] : comments.comments.map((c) => c.comment_id), outcome]);
    });
    return { tracker, heard };
  }

  it('tells a take, then the first outcome only', () => {
    const { tracker, heard } = watched();
    const key = tracker.take('send|t1|note', { comments: ids('c-1', 'c-2') });
    tracker.settle(key, { refused: 'No credits left.' });
    tracker.settle(key, 'dropped');
    expect(heard).toEqual([
      [['c-1', 'c-2'], 'began'],
      [['c-1', 'c-2'], { refused: 'No credits left.' }],
    ]);
  });

  it('keeps comments held through a hand-off, until the request that took them on settles', () => {
    const { tracker, heard } = watched();
    const key = tracker.take('send|t1|note', { comments: ids('c-1') });
    tracker.settle(key, 'handedOff');
    expect(heard).toEqual([[['c-1'], 'began']]);
    // The scheduled retry goes out under the same key and settles for them.
    tracker.take('retry|t1', { key, comments: ids('c-1') });
    tracker.settle(key, 'accepted');
    expect(heard.map(([, outcome]) => outcome)).toEqual(['began', 'began', 'accepted']);
  });

  it('settles a comment once, for the latest request to carry it', () => {
    const { tracker, heard } = watched();
    const parked = tracker.take('send|t1|note', { alongside: true, comments: ids('c-1', 'c-2') });
    const resend = tracker.take('send|t1|again', { alongside: true, comments: ids('c-2') });
    tracker.settle(parked, 'dropped');
    tracker.settle(resend, 'accepted');
    expect(heard.slice(2)).toEqual([
      [['c-1'], 'dropped'],
      [['c-2'], 'accepted'],
    ]);
  });

  it('says nothing for a request that carries no comments', () => {
    const { tracker, heard } = watched();
    const key = tracker.take('send|t1|plain', { comments: ids() });
    tracker.settle(key, 'dropped');
    expect(heard).toEqual([]);
  });
});

describe('sendFingerprint', () => {
  const comments = (...ids: string[]) => ({ ids, reading: 'chat' as const });

  it('is the plain send fingerprint when no file comments ride along', () => {
    expect(sendFingerprint('t1', 'hello')).toBe(sendFingerprint('t1', 'hello', comments()));
  });

  it('tells the same note with other comments apart, whatever order they come in', () => {
    const one = sendFingerprint('t1', 'note', comments('c-2', 'c-1'));
    expect(sendFingerprint('t1', 'note', comments('c-1', 'c-2'))).toBe(one);
    expect(sendFingerprint('t1', 'note', { ids: ['c-1', 'c-2'], reading: 'file' })).toBe(one);
    expect(sendFingerprint('t1', 'note', comments('c-1'))).not.toBe(one);
    expect(sendFingerprint('t1', 'note')).not.toBe(one);
  });

  it('tells two selections in one widget apart, and a re-send of either the same', () => {
    const picked = (year: number) => [{ widget_type: 'chat.show_widget', widget_id: 'w1', label: 'Years', text: `picked ${year}`, data: {}, captured_at: String(Math.random()) }];
    const one = sendFingerprint('t1', 'Compare', null, undefined, picked(2024));
    expect(sendFingerprint('t1', 'Compare', null, undefined, picked(2024))).toBe(one);
    expect(sendFingerprint('t1', 'Compare', null, undefined, picked(2025))).not.toBe(one);
    expect(sendFingerprint('t1', 'Compare', null, undefined, [])).toBe(sendFingerprint('t1', 'Compare'));
  });

  it('tells whoever shows the comments that a stop handed them back', () => {
    const tracker = createRequestKeyTracker();
    const heard: unknown[] = [];
    tracker.watchComments((_comments, outcome) => heard.push(outcome));
    tracker.returned({ ids: ['c-1'], reading: 'chat' });
    expect(heard).toEqual(['returned']);
  });
});
