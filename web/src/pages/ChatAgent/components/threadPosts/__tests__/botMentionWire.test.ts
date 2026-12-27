// @vitest-environment node
import { describe, expect, it } from 'vitest';
import { groupHandle, readMentionSource, readThreadPostArtifact, threadLabel } from '../botMentionWire';
import { reportRowProvenance } from '../../../session/provenance';

describe('readMentionSource', () => {
  it('reads the mention a replay carries', () => {
    const provenance = reportRowProvenance({
      kind: 'mention', thread_id: 't1', thread_handle: 'nvda-margins-4821', thread_title: 'NVDA margins',
      workspace_id: 'w1', workspace_name: 'Semis coverage', post_id: 'p1', sender_name: 'Alan', text: 'redo the NVDA comps',
    });
    expect(provenance).toEqual({
      kind: 'mention', threadId: 't1', threadHandle: 'nvda-margins-4821', threadTitle: 'NVDA margins',
      workspaceId: 'w1', workspaceName: 'Semis coverage', postId: 'p1', senderName: 'Alan', text: 'redo the NVDA comps', files: [],
    });
  });

  it("reads the post's files, leaving out an entry it cannot name", () => {
    const provenance = readMentionSource({
      kind: 'mention', thread_id: 't1', post_id: 'p1',
      files: [
        { file_id: 'f1', name: 'deck.pdf', mime_type: 'application/pdf', size: 2048 },
        { file_id: '', name: 'nameless' },
        { name: 'no-id.png' },
        { file_id: 'f2', name: 'q3.xlsx' },
      ],
    } as Parameters<typeof readMentionSource>[0]);
    expect(provenance?.files).toEqual([
      { file_id: 'f1', name: 'deck.pdf', mime_type: 'application/pdf', size: 2048 },
      { file_id: 'f2', name: 'q3.xlsx', mime_type: '', size: 0 },
    ]);
  });

  it("reads who called a shared bot, and names nobody without an id", () => {
    const at = (caller: unknown) => readMentionSource({ kind: 'mention', thread_id: 't1', caller } as Parameters<typeof readMentionSource>[0]);
    expect(at({ user_id: 'u-bo', name: 'Bo Bell' })?.caller).toEqual({ userId: 'u-bo', name: 'Bo Bell' });
    expect(at({ user_id: 'u-bo' })?.caller).toEqual({ userId: 'u-bo', name: null });
    expect(at({ name: 'Bo Bell' })).not.toHaveProperty('caller');
    expect(at(null)).not.toHaveProperty('caller');
  });

  it('draws nothing for a mention that names no thread', () => {
    expect(readMentionSource({ kind: 'mention', thread_id: '' })).toBeNull();
  });
});

describe('readThreadPostArtifact', () => {
  it('reads where a send posted', () => {
    const note = readThreadPostArtifact({
      type: 'thread_post', post_id: 'p2', thread_id: 't1', thread_handle: 'nvda-margins-4821', thread_title: 'NVDA margins', workspace_name: 'Semis coverage',
    });
    expect(note).toEqual({ postId: 'p2', threadId: 't1', threadHandle: 'nvda-margins-4821', threadTitle: 'NVDA margins', workspaceName: 'Semis coverage', files: [] });
    expect(threadLabel(note!)).toBe('NVDA margins');
  });

  it('reads the files a post carried', () => {
    const note = readThreadPostArtifact({
      type: 'thread_post', post_id: 'p2', thread_id: 't1',
      files: [{ file_id: 'f1', name: 'brief.md', mime_type: 'text/markdown', size: 12 }, { name: 'no id' }],
    });
    expect(note?.files).toEqual([{ file_id: 'f1', name: 'brief.md', mime_type: 'text/markdown', size: 12 }]);
  });

  it('names a group chat by its handle when it has no name', () => {
    expect(threadLabel(readThreadPostArtifact({ type: 'thread_post', thread_id: 't1', thread_handle: 'nvda-margins-4821' })!)).toBe('nvda-margins-4821');
  });

  it('reads no other artifact', () => {
    expect(readThreadPostArtifact({ type: 'message_delivery', thread_id: 't1' })).toBeNull();
    expect(readThreadPostArtifact(null)).toBeNull();
  });
});

describe('groupHandle', () => {
  it('reads the handle of a group address', () => {
    expect(groupHandle('group:tsmc-capex-4248')).toBe('tsmc-capex-4248');
  });
  it('reads the handle of one of its messages', () => {
    expect(groupHandle('group:tsmc-capex-4248#12')).toBe('tsmc-capex-4248');
  });
  it('is null for anything else', () => {
    expect(groupHandle('slack:T1/C2')).toBeNull();
    expect(groupHandle('thread:tsmc-capex-4248')).toBeNull();
    expect(groupHandle('group:')).toBeNull();
    expect(groupHandle(undefined)).toBeNull();
  });
});
