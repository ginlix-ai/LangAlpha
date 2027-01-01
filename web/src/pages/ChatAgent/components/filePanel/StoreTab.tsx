import React, { Suspense, useCallback } from 'react';
import type { OpenFileHandler } from '../../utils/fileLocation';
import type { PanelTarget } from './types';
import { withCopy } from '@/i18n';
import { importAgain } from '@/lib/importAgain';
import { lazyView } from '@/lib/lazyWithMotion';

const MemoryPanel = lazyView(importAgain(() => import('../MemoryPanel')));
const StatusPanel = lazyView(withCopy(importAgain(() => import('../StatusPanel')), ['automation']));

interface StoreTabProps {
  kind: 'memory' | 'status';
  workspaceId: string;
  /** Read for the entry a memory target names; the body clears it once selected. */
  target: PanelTarget | null;
  onTargetMemoryHandled?: (seq?: number) => void;
  onOpenFile: OpenFileHandler | null;
}

/**
 * The body of a memory or status tab: the store's own panel, or the chat's
 * thread status. A memory target is not consumed on arrival like a file's:
 * the body selects the entry once the store's list resolves, and says so
 * then, naming the ask it had so a later one is not cleared with it.
 */
export function StoreTab({ kind, workspaceId, target, onTargetMemoryHandled, onOpenFile }: StoreTabProps): React.ReactElement {
  const onOpen = onOpenFile ?? undefined;
  // Stable per ask: the bodies keep these in effect deps.
  const seq = target?.seq;
  const memoryHandled = useCallback(() => onTargetMemoryHandled?.(seq), [onTargetMemoryHandled, seq]);
  const body = (): React.ReactNode => {
    switch (kind) {
      case 'memory':
        return (
          <MemoryPanel
            workspaceId={workspaceId}
            targetKey={target?.kind === 'memory' ? target.key : null}
            targetTier={target?.kind === 'memory' ? target.tier : null}
            onTargetHandled={memoryHandled}
            onOpenFile={onOpen}
          />
        );
      case 'status':
        return <StatusPanel />;
      default:
        return kind satisfies never;
    }
  };
  return <Suspense fallback={null}>{body()}</Suspense>;
}
