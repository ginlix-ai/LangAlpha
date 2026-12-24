/**
 * A group chat's two tabs: a message with its comments (one slot that turns
 * into the next message's, a step Back undoing it) and a post's file (on loan
 * as a Drive file is). Neither is ever stored.
 */
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { act, renderHook } from '@testing-library/react';
import { userLocalStorage } from '@/lib/userStorage';
import type { ThreadPostFile } from '@/types/bots';
import { panelWidthKind } from '../panelWidths';
import { isOneShotKind, type PanelTarget } from '../types';
import { threadTabsStorageKey, useFileTabs, type FileTab, type FileTabsApi } from '../useFileTabs';
import { usePanelTarget } from '../usePanelTarget';
import type { PreviewsApi } from '../usePreviews';

beforeEach(() => localStorage.clear());

const kinds = (tabs: FileTab[]) => tabs.map((t) => t.kind);
const post = (postId: string, byName = 'Kit') => ({ threadId: 'g1', postId, byName, mine: false });
const file = (fileId: string, name = `${fileId}.md`): ThreadPostFile => ({ file_id: fileId, name, mime_type: 'text/markdown', size: 10 });
const postFile = (postId: string, f: ThreadPostFile) => ({
  threadId: 'g1', postId, messageId: postId, file: f, byName: 'Kit', mine: false, at: '2026-12-16T15:57:00Z', comment: false,
});

describe('a group chat message tab', () => {
  it('is one slot: another message turns it into that one, and Back returns to the first', () => {
    const { result } = renderHook(() => useFileTabs('ws'));
    act(() => result.current.openFile('notes.md', { pin: true }));
    act(() => result.current.openPost(post('p1')));
    act(() => result.current.openPost(post('p2', 'Bo')));

    expect(kinds(result.current.tabs)).toEqual(['file', 'post']);
    expect(result.current.activeTab).toMatchObject({ kind: 'post', postId: 'p2', byName: 'Bo' });
    act(() => result.current.stepHistory(result.current.activeId, 'back'));
    expect(result.current.activeTab).toMatchObject({ kind: 'post', postId: 'p1' });
  });

  it('comes to the front for the message it shows, adding no step', () => {
    const { result } = renderHook(() => useFileTabs('ws'));
    act(() => result.current.openPost(post('p1')));
    const id = result.current.activeId;
    const before = result.current.historyTarget(id, 'back');
    act(() => result.current.openFile('notes.md'));
    act(() => result.current.openPost(post('p1')));

    expect(result.current.activeId).toBe(id);
    expect(result.current.historyTarget(id, 'back')).toEqual(before);
  });

  it('stands at a detail width', () => {
    expect(panelWidthKind('post')).toBe('detail');
    expect(panelWidthKind('postFile')).toBe('document');
  });
});

describe('a group chat file tab', () => {
  it('opens on loan, the next file taking its place, and a pinned one stays', () => {
    const { result } = renderHook(() => useFileTabs('ws'));
    act(() => result.current.openPostFile(postFile('p1', file('a'))));
    act(() => result.current.openPostFile(postFile('p1', file('b'))));
    expect(kinds(result.current.tabs)).toEqual(['postFile']);
    expect(result.current.activeTab).toMatchObject({ kind: 'postFile', preview: true, file: { file_id: 'b' } });

    act(() => result.current.pinTab(result.current.activeId));
    act(() => result.current.openPostFile(postFile('p2', file('c'))));
    expect(kinds(result.current.tabs)).toEqual(['postFile', 'postFile']);
    expect(result.current.tabs[0]).toMatchObject({ preview: false, file: { file_id: 'b' } });
  });

  it('is one tab per file of a post, the same file on another post being another', () => {
    const { result } = renderHook(() => useFileTabs('ws'));
    act(() => result.current.openPostFile({ ...postFile('p1', file('a')), pin: true }));
    act(() => result.current.openPostFile({ ...postFile('p2', file('a')), pin: true }));
    act(() => result.current.openPostFile(postFile('p1', file('a'))));
    expect(result.current.tabs).toHaveLength(2);
    expect(result.current.activeTab).toMatchObject({ postId: 'p1', preview: false });
  });

  it('never takes the message tab for a file, nor a file for the message', () => {
    const { result } = renderHook(() => useFileTabs('ws'));
    act(() => result.current.openPost(post('p1')));
    act(() => result.current.openPostFile(postFile('p1', file('a'))));
    act(() => result.current.openPost(post('p2')));
    expect(kinds(result.current.tabs)).toEqual(['post', 'postFile']);
    expect(result.current.activeTab).toMatchObject({ kind: 'post', postId: 'p2' });
  });

  it('stores neither kind', () => {
    const { result } = renderHook(() => useFileTabs('ws', 't1'));
    act(() => result.current.openFile('a.md', { pin: true }));
    act(() => result.current.openPost(post('p1')));
    act(() => result.current.openPostFile({ ...postFile('p1', file('a')), pin: true }));
    expect(JSON.parse(userLocalStorage.getItem(threadTabsStorageKey('ws', 't1'))!).tabs).toEqual([
      { kind: 'file', path: 'a.md', preview: false },
    ]);
  });
});

describe('a group chat ask to the panel', () => {
  function land(target: PanelTarget) {
    const tabs = { openPost: vi.fn(), openPostFile: vi.fn() };
    const onTargetHandled = vi.fn();
    renderHook(() => usePanelTarget({
      target,
      tabs: tabs as unknown as FileTabsApi,
      previews: {} as PreviewsApi,
      openFileRef: vi.fn(),
      cancelPending: vi.fn(),
      clearSearch: vi.fn(),
      setTreeOpen: vi.fn(),
      setScopeDir: vi.fn(),
      onTargetHandled,
      drive: true,
    }));
    return { ...tabs, onTargetHandled };
  }

  it('opens the message tab once and lets the ask go', () => {
    const { openPost, onTargetHandled } = land({ kind: 'post', seq: 4, ...post('p1') });
    expect(openPost).toHaveBeenCalledWith(post('p1'));
    expect(onTargetHandled).toHaveBeenCalledWith(4);
    expect(isOneShotKind('post')).toBe(true);
  });

  it('opens the file tab, pinned where asked, and lets the ask go', () => {
    const spec = postFile('p1', file('a'));
    const { openPostFile, onTargetHandled } = land({ kind: 'postFile', seq: 5, pin: true, ...spec });
    expect(openPostFile).toHaveBeenCalledWith({ ...spec, pin: true });
    expect(onTargetHandled).toHaveBeenCalledWith(5);
    expect(isOneShotKind('postFile')).toBe(true);
  });
});
