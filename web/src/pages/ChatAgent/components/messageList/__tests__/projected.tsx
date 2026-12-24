/**
 * A message's parts drawn as the list draws them: projected once, in the
 * scope the test's context gives (a bot's conversation, the workspace's
 * root), and handed to the component that draws them. For tests that start
 * from a message's raw parts rather than from a list.
 */
import React, { useMemo } from 'react';
import { useBotChatMode } from '@/lib/transcriptDisplay';
import type { CallDraft, PendingToolCallChunk } from '@/types/chat';
import { useWorkspaceFolders } from '../../../contexts/WorkspaceContext';
import { projectContent, projectMessageContent, type ContentInput } from '../contentProjection';
import { MessageBubble } from '../MessageBubble';
import { MessageContentSegments } from '../MessageContentSegments';
import type { ContentSegmentRecord } from '../types';

type SegmentsProps = Omit<React.ComponentProps<typeof MessageContentSegments>, 'contentProjection'> & {
  segments: ContentSegmentRecord[];
  reasoningProcesses: ContentInput['reasoningProcesses'];
  pendingToolCallChunks?: Record<string, PendingToolCallChunk>;
  callDrafts?: Record<string, CallDraft>;
  isSubagentView?: boolean;
};

export function ProjectedSegments({ segments, reasoningProcesses, pendingToolCallChunks, callDrafts, isSubagentView, ...props }: SegmentsProps) {
  const { conversation } = useBotChatMode();
  const root = useWorkspaceFolders()?.rootDir;
  const { toolCallProcesses, isStreaming } = props;
  const projection = useMemo(() => projectContent({
    segments, reasoningProcesses, toolCallProcesses, pendingToolCallChunks, callDrafts, isStreaming, isSubagentView, conversation, root,
  }), [segments, reasoningProcesses, toolCallProcesses, pendingToolCallChunks, callDrafts, isStreaming, isSubagentView, conversation, root]);
  return <MessageContentSegments {...props} contentProjection={projection} />;
}

type BubbleProps = Omit<React.ComponentProps<typeof MessageBubble>, 'contentProjection'>;

export function ProjectedBubble(props: BubbleProps) {
  const { conversation } = useBotChatMode();
  const root = useWorkspaceFolders()?.rootDir;
  const projection = projectMessageContent(props.message, { subagent: props.isSubagentView, root, conversation });
  return <MessageBubble {...props} contentProjection={projection} />;
}
