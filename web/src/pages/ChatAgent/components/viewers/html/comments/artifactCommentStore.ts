import { useState } from 'react';
import { readFailed, useArtifactComments, useArtifactRecord, useCommentRecord } from '@/hooks/useArtifact';
import type { ArtifactComment, TargetKind } from '@/types/api';
import { useOtherTimeframeRecords, useOtherTimeframes } from '../../../artifactComments/useOtherTimeframes';
import {
  useProvidedCommentStore, type CommentPlaceKind, type CommentStore, type CommentsAsk, type CommentTally, type SendingAsk, type StoreSending, type StoredComments,
} from './commentStore';
import { useLayerSending } from './useLayerSending';

const NONE: ArtifactComment[] = [];

/**
 * The owner's comments on their files, charts and Drive files of `kind`: kept
 * on the target's record, sent to the agent in a thread, queued, resolved,
 * edited and deleted. What every surface draws unless it provides another
 * store.
 */
function ownerStore(kind: TargetKind): CommentStore {
  function useComments({ workspaceId, path, ensure, others }: CommentsAsk): StoredComments {
    const target = { kind, path };
    const record = useCommentRecord(workspaceId, target, { ensure });
    const commentsQuery = useArtifactComments(record.artifact?.artifact_id ?? null);
    const elsewhere = useOtherTimeframes(workspaceId, target, { enabled: others !== null, listed: others?.listed ?? false });
    return {
      comments: commentsQuery.data,
      loaded: record.loaded,
      fetching: commentsQuery.isFetching,
      failed: record.failed,
      retry: record.retry,
      record: { artifact: record.artifact, hashable: record.hashable, elsewhere },
    };
  }

  function useTally({ workspaceId, path, chart }: { workspaceId: string; path: string; chart: boolean }): CommentTally {
    const target = { kind, path };
    const recordQuery = useArtifactRecord(workspaceId, target);
    const artifact = recordQuery.data;
    const commentsQuery = useArtifactComments(artifact?.artifact_id);
    // A chart counts every timeframe of its ticker, each kept on a record of
    // its own: its pins show only on their own, so the count says what the
    // others hold.
    const others = useOtherTimeframeRecords(workspaceId, target, chart);
    return {
      comments: artifact === null ? NONE : commentsQuery.data,
      failed: readFailed(recordQuery) || readFailed(commentsQuery) || others.failed,
      record: {
        artifact,
        target,
        extraOpen: others.records.reduce((n, c) => n + c.open_comments, 0),
        extraUnread: others.records.reduce((n, c) => n + c.unread, 0),
        elsewhere: others.records.some((c) => c.comment_count !== 0),
      },
    };
  }

  function useSending({ path, draftPath, ...ask }: SendingAsk): StoreSending {
    return { moves: { kind, ...useLayerSending({ ...ask, doc: { kind, path }, draft: { kind, path: draftPath } }) } };
  }

  /** A reply is written in its card, and goes with it. */
  function useReplyDraft() {
    return useState('');
  }

  return { key: 'artifact', drafts: null, pictures: true, useComments, useTally, useSending, useReplyDraft };
}

const OWNER_STORES: Record<TargetKind, CommentStore> = { file: ownerStore('file'), chart: ownerStore('chart'), drive: ownerStore('drive') };

/**
 * The store keeping the comments on a place of `kind`: the one its surface
 * provides, else the owner's records. A group chat's file is drawn only in
 * its chat, which provides its store; elsewhere it has none to draw.
 */
export function useCommentStore(kind: TargetKind): CommentStore;
export function useCommentStore(kind: CommentPlaceKind): CommentStore | null;
export function useCommentStore(kind: CommentPlaceKind): CommentStore | null {
  return useProvidedCommentStore() ?? (kind === 'post' ? null : OWNER_STORES[kind]);
}
