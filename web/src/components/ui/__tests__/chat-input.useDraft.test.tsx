/**
 * A composer keeps what of a saved draft it does not hold: a thread's box,
 * which has no quotes, opening a group chat's draft writes it back with the
 * quote it found. A box that holds quotes saves its own, none included.
 */
import { describe, expect, it, vi } from 'vitest';
import { renderHook } from '@testing-library/react';
import { draftKeys, flushDrafts, readDraft, scheduleDraftSave, type DraftPostQuote } from '@/lib/composerDrafts';
import { useComposerDraft } from '../chat-input.useDraft';

const quote: DraftPostQuote = { post_id: 'p1', text: 'HBM is sold out', whole: false, author: { kind: 'member', user_id: 'bo', name: 'Bo' } };
const NONE: never[] = [];
let n = 0;

function host(key: string, owned?: { quote: DraftPostQuote | null }) {
  const fill = vi.fn();
  const props = (text: string) => ({
    draftKey: key, text, mentions: NONE, commands: NONE, files: NONE,
    ...(owned ? { quote: owned.quote } : {}),
    fill, restoreFiles: vi.fn(), forgetFiles: vi.fn(),
  });
  const view = renderHook(({ text }) => useComposerDraft(props(text)), { initialProps: { text: 'about HBM' } });
  return { ...view, fill, type: (text: string) => view.rerender({ text }) };
}

describe('useComposerDraft', () => {
  it('keeps a saved quote a box without quotes does not hold', () => {
    const key = draftKeys.thread(`g${++n}`);
    scheduleDraftSave(key, { text: 'about HBM', mentions: [], commands: [], files: [], quote });
    flushDrafts();
    const box = host(key);
    box.type('about HBM supply');
    flushDrafts();
    expect(readDraft(key)).toMatchObject({ text: 'about HBM supply', quote });
    box.unmount();
    expect(readDraft(key)?.quote).toEqual(quote);
  });

  it('saves the quote a box holds, and none once it holds none', () => {
    const key = draftKeys.thread(`g${++n}`);
    scheduleDraftSave(key, { text: 'about HBM', mentions: [], commands: [], files: [], quote });
    flushDrafts();
    const box = host(key, { quote: null });
    box.type('no quote now');
    flushDrafts();
    expect(readDraft(key)?.text).toBe('no quote now');
    expect(readDraft(key)?.quote).toBeUndefined();
  });

  it('lets the quote go with the draft as a send takes it', () => {
    const key = draftKeys.thread(`g${++n}`);
    scheduleDraftSave(key, { text: 'about HBM', mentions: [], commands: [], files: [], quote });
    flushDrafts();
    const box = host(key);
    box.result.current.dropDraft();
    box.type('');
    flushDrafts();
    expect(readDraft(key)).toBeNull();
  });
});
