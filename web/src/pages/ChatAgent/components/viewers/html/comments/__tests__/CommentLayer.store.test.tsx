/**
 * The layer reads and writes only through its store: with none provided it
 * reads the owner's records as it always has; with one provided it draws
 * that store's comments, writes a new one through that store's create, in
 * that store's box, and never looks an owner's record up.
 */
import { act, fireEvent, screen, waitFor } from '@testing-library/react';
import { useState } from 'react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { renderWithProviders } from '@/test/utils';
import type { ArtifactComment } from '@/types/api';
import type { PageToViewer } from '../../pageProtocol';
import { CommentStoreContext, type CommentCalls, type CommentPlace, type CommentStore, type StoreComposerProps } from '../commentStore';
import { DRAFT_ID } from '../pinPlaces';

const comment = (id: string, number: number) => ({
  comment_id: id,
  artifact_id: '',
  number,
  kind: 'file',
  status: 'open',
  delivery: 'sent',
  thread_id: null,
  unread: 0,
  anchor: { kind: 'element', path: `#${id}` },
  messages: [{ message_id: `${id}-m`, seq: 1, author: 'user', body: 'hello', sent_at: null, request_key: null, thread_id: null, created_at: '' }],
}) as unknown as ArtifactComment;

// Stable across renders, as the query hooks' results are.
const { recordsRead, record, none } = vi.hoisted(() => ({
  recordsRead: [] as { kind: string; path: string }[],
  record: { artifact: { artifact_id: 'a1', open_comments: 0, latest_seq: 0, shared: false, path: 'r.html' }, error: null, loaded: true, hashable: false, failed: false, retry: () => {} },
  none: { data: [], isSuccess: true },
}));
vi.mock('@/hooks/useArtifact', async (importOriginal) => ({
  ...(await importOriginal<Record<string, unknown>>()),
  useCommentRecord: (_workspaceId: string, target: { kind: string; path: string }) => {
    recordsRead.push(target);
    return record;
  },
  useArtifactComments: () => none,
  useArtifactStatus: () => ({ data: undefined }),
}));

import CommentLayer from '../CommentLayer';

function FakeComposer({ value, onChange, onSubmit, replyTo }: StoreComposerProps) {
  return (
    <div data-testid={replyTo ? 'fake-reply' : 'fake-composer'}>
      <textarea data-testid="fake-field" value={value} onChange={(e) => onChange(e.target.value)} />
      <button type="button" onClick={() => void onSubmit({ text: value, bot: null })}>go</button>
    </div>
  );
}

const SPOTS = [comment('s1', 1)];

function fakeStore(create: CommentCalls['create']): CommentStore {
  return {
    key: 'fake',
    drafts: 'fake',
    pictures: false,
    useComments: () => ({ comments: SPOTS, loaded: true, fetching: false, failed: false, retry: () => {} }),
    useTally: () => ({ comments: SPOTS, failed: false }),
    useSending: () => ({ calls: { Composer: FakeComposer, create } }),
    useReplyDraft: () => useState(''),
  };
}

afterEach(() => {
  vi.restoreAllMocks();
  recordsRead.length = 0;
});

function setup(store: CommentStore | null, target: CommentPlace) {
  let send: (message: PageToViewer) => void = () => {};
  const post = vi.fn();
  const ui = { modeTab: 't', listTab: null, showDoc: () => () => {}, showDraft: vi.fn(), setList: vi.fn(), setMode: vi.fn(), registerWordsTaker: vi.fn(() => () => {}) };
  const bridge = {
    session: 's',
    path: target.path,
    ready: true,
    post,
    subscribe: (listener: (message: PageToViewer) => void) => {
      send = listener;
      return () => {};
    },
  };
  const layer = (
    <CommentLayer tabId="t" workspaceId="ws" target={target} bridge={bridge as never} view={{ key: 'k', shown: true } as never} active ui={ui as never} />
  );
  renderWithProviders(store ? <CommentStoreContext value={store}>{layer}</CommentStoreContext> : layer);
  const anchors = () => {
    const last = post.mock.calls.map(([m]) => m).filter((m) => m.type === 'page:anchors').at(-1);
    return ((last?.items ?? []) as { id: string }[]).map((item) => item.id);
  };
  const pick = () => act(() => send({
    type: 'page:pick',
    anchor: { kind: 'element', path: '#a' },
    rect: { x: 10, y: 20, width: 100, height: 30 },
    title: 'Report',
    press: null,
  } as PageToViewer));
  return { anchors, pick };
}

describe('the comment layer over its store', () => {
  it('reads the owner\'s records with no store provided', () => {
    setup(null, { kind: 'file', path: 'r.html' });
    expect(recordsRead.length).toBeGreaterThan(0);
    expect(recordsRead.every((t) => t.kind === 'file')).toBe(true);
  });

  it('draws a provided store\'s comments and writes through it, in its box, with no owner\'s record', async () => {
    const create = vi.fn(async () => comment('s2', 2));
    const { anchors, pick } = setup(fakeStore(create), { kind: 'post', path: 'p1/f1' });
    expect(anchors()).toEqual(['s1']);

    pick();
    expect(anchors()).toContain(DRAFT_ID);
    fireEvent.change(await screen.findByTestId('fake-field'), { target: { value: 'tighten this' } });
    fireEvent.click(screen.getByText('go'));
    await waitFor(() => expect(create).toHaveBeenCalled());
    expect(create).toHaveBeenCalledWith({ path: 'p1/f1', anchor: { kind: 'element', path: '#a' } }, { text: 'tighten this', bot: null });
    expect(recordsRead).toEqual([]);
  });
});
