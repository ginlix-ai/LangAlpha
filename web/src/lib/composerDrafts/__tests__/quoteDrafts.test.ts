import { describe, expect, it, vi } from 'vitest';
import { draftKeys, flushDrafts, forgetThreadDraft, readDraft, scheduleDraftSave } from '../store';

const { deleteAttachment } = vi.hoisted(() => ({ deleteAttachment: vi.fn().mockResolvedValue(undefined) }));
vi.mock('@/pages/ChatAgent/utils/api/attachments', () => ({ deleteAttachment }));

const quote = { post_id: 'p1', text: 'HBM is sold out', whole: false, author: { kind: 'member' as const, user_id: 'bo', name: 'Bo' } };
const words = (text: string) => ({ text, mentions: [], commands: [], files: [] });

describe('group chat drafts', () => {
  it('keeps a quote with no words as a draft, and reads it back', () => {
    const key = draftKeys.comments('t1', 'p1');
    scheduleDraftSave(key, { ...words(''), quote });
    flushDrafts();
    expect(readDraft(key)?.quote).toEqual(quote);
  });

  it("forgets a deleted chat's comment drafts with its own, and no other chat's", () => {
    scheduleDraftSave(draftKeys.thread('t2'), words('main'));
    scheduleDraftSave(draftKeys.comments('t2', 'p1'), words('a comment'));
    scheduleDraftSave(draftKeys.comments('t3', 'p1'), words('elsewhere'));
    flushDrafts();
    forgetThreadDraft('t2');
    expect(readDraft(draftKeys.thread('t2'))).toBeNull();
    expect(readDraft(draftKeys.comments('t2', 'p1'))).toBeNull();
    expect(readDraft(draftKeys.comments('t3', 'p1'))?.text).toBe('elsewhere');
  });

  it("deletes the uploads of a deleted chat's comment and spot drafts, kept or waiting", async () => {
    const file = (attachmentId: string) => ({ id: attachmentId, name: 'a.csv', type: 'text/csv', mime: 'text/csv', size: 1, lastModified: 0, attachmentId });
    scheduleDraftSave(draftKeys.comments('t4', 'p1'), { ...words('kept'), files: [file('att-kept')] });
    flushDrafts();
    scheduleDraftSave(draftKeys.spot('t4', 'c1'), { ...words('waiting'), files: [file('att-waiting')] });
    scheduleDraftSave(draftKeys.comments('t5', 'p1'), { ...words('elsewhere'), files: [file('att-other')] });
    forgetThreadDraft('t4');
    await vi.waitFor(() => expect(deleteAttachment).toHaveBeenCalledTimes(2));
    expect(deleteAttachment.mock.calls.map(([id]) => id).sort()).toEqual(['att-kept', 'att-waiting']);
  });
});
