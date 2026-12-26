import React from 'react';
import { useTranslation } from 'react-i18next';
import { useNow } from '@/hooks/useNow';
import { formatThoughtFor } from '@/lib/elapsed';
import { cn } from '@/lib/utils';
import { RunGlyph } from './messageList/runCard';

/** Seconds since the call was made, hidden from a screen reader, which would hear every tick. */
function CallClock({ startedAt }: { startedAt: number }): React.ReactElement {
  const { t } = useTranslation();
  const now = useNow(1000);
  return <span aria-hidden>· {formatThoughtFor(now - startedAt, t)}</span>;
}

/** That a call is still out, and for how long once that is known: what its detail says where the answer will be. */
export function RunningCall({ startedAt, className }: { startedAt?: number; className?: string }): React.ReactElement {
  const { t } = useTranslation();
  return (
    <div
      role="status"
      className={cn('flex items-center gap-1.5 font-mono text-[0.71875rem] tabular-nums text-(--color-text-tertiary)', className)}
    >
      <RunGlyph kind="live" />
      <span>{t('toolArtifact:callRunning')}</span>
      {startedAt !== undefined && <CallClock startedAt={startedAt} />}
    </div>
  );
}
