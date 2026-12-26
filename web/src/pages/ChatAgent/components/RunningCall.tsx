import React from 'react';
import { useTranslation } from 'react-i18next';
import { useNow } from '@/hooks/useNow';
import { formatThoughtFor } from '@/lib/elapsed';
import { cn } from '@/lib/utils';
import { callStartedAt, isCallRunning } from './callState';
import { RunGlyph } from './messageList/runCard';
import type { ToolCallProcessRecord } from './ToolCallDetailView';

/** Seconds since the call was made, hidden from a screen reader, which would hear every tick. */
function CallClock({ startedAt }: { startedAt: number }): React.ReactElement {
  const { t } = useTranslation();
  const now = useNow(1000);
  return <span aria-hidden>· {formatThoughtFor(now - startedAt, t)}</span>;
}

/**
 * Where a call that is out stands, in its detail, where the answer will be:
 * running, and for how long once that is known, or waiting for the user.
 * `startedAt` says when it began where the page did not see it made.
 */
export function RunningCall({ call, startedAt = callStartedAt(call), className }: {
  call: ToolCallProcessRecord;
  startedAt?: number;
  className?: string;
}): React.ReactElement {
  const { t } = useTranslation();
  const running = isCallRunning(call);
  return (
    <div
      role="status"
      className={cn('flex items-center gap-1.5 font-mono text-[0.71875rem] tabular-nums text-(--color-text-tertiary)', className)}
    >
      <RunGlyph kind={running ? 'live' : 'ring'} />
      <span>{t(running ? 'toolArtifact:callRunning' : 'toolArtifact:callPaused')}</span>
      {running && startedAt !== undefined && <CallClock startedAt={startedAt} />}
    </div>
  );
}
