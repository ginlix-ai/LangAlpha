/**
 * Artifacts about the workspace rather than the transcript: a file the agent
 * wrote, a preview server it started, or a pack's (a chart layer it stored).
 * They are honored from either lane, since a subagent's changes the same
 * workspace the panels show; the transcript draws nothing for them (a pack
 * draws what its calls made from their results).
 */

import streamParts from 'virtual:packs/chatStream';
import { mergeLookup } from '@/packs/merge';
import type { ChatStreamPart } from '@/packs/slots/chatStream';
import type { CommandReportSource } from '@/types/api';
import type { SSEEvent } from '../types';
import type { StreamRuntime } from '../runtime';

type PackArtifact = NonNullable<ChatStreamPart['artifacts']>[string];

/** Base's own, by `artifact_type`; a pack's join them, and one that takes a name base or another pack has fails at load. */
const PACK_ARTIFACTS = mergeLookup<PackArtifact | null>(
  'side-channel artifacts',
  { file_operation: null, preview_url: null },
  streamParts.map(({ pack, part }) => ({ pack, entries: part.artifacts })),
);

const REPORT_READERS = streamParts.flatMap(({ part }) => (part.reported ? [part.reported] : []));

/** Apply `event` if it is one of these. False for any other artifact. */
export function applySideChannelArtifact(
  event: SSEEvent,
  rt: Pick<StreamRuntime, 'queryClient' | 'onFileArtifact' | 'onPreviewUrl'>,
  refs: { isReconnect?: boolean },
): boolean {
  switch (event.artifact_type) {
    case 'file_operation':
      rt.onFileArtifact?.(event);
      return true;
    case 'preview_url': {
      const payload = (event.payload || {}) as Record<string, unknown>;
      rt.onPreviewUrl?.({
        url: '', // resolved by ChatView via the authenticated endpoint
        port: payload.port as number,
        title: payload.title as string | undefined,
        command: payload.command as string | undefined,
        path: payload.path as string | undefined,
        loading: true,
      });
      return true;
    }
    default: {
      const type = event.artifact_type;
      const apply = typeof type === 'string' && Object.hasOwn(PACK_ARTIFACTS, type) ? PACK_ARTIFACTS[type] : null;
      if (!apply) return false;
      apply(event.payload, { queryClient: rt.queryClient, replay: refs.isReconnect === true });
      return true;
    }
  }
}

/** A background command's report reached the stream: what it did for a pack after its hand-off came with no stream. */
export function applyCommandReport(source: CommandReportSource, rt: Pick<StreamRuntime, 'queryClient'>): void {
  for (const reported of REPORT_READERS) reported(source, rt.queryClient);
}
