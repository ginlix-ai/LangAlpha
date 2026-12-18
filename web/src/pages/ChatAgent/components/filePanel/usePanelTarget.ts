import { useLayoutEffect, useRef } from 'react';
import type { CommentAsk } from '../viewers/html/comments/useCommentUi';
import { packTabKind } from './tabKinds';
import type { PanelTarget } from './types';
import type { FileTabsApi } from './useFileTabs';
import type { PreviewsApi } from './usePreviews';
import type { useFileRefOpen } from './useFileRefOpen';

interface PanelTargetArgs {
  target: PanelTarget | null;
  tabs: FileTabsApi;
  previews: PreviewsApi;
  openFileRef: ReturnType<typeof useFileRefOpen>['openFileRef'];
  /** Drops a reference still resolving, so it cannot land over the tab this ask opens. */
  cancelPending: () => void;
  clearSearch: () => void;
  setTreeOpen: (open: boolean) => void;
  setScopeDir: (dir: string | null) => void;
  /** Called with the ask's `seq` for a kind consumed on arrival (`ONE_SHOT_KINDS`);
   *  a memory target is cleared by its tab's body instead, once it has the entry. */
  onTargetHandled?: (seq?: number) => void;
  /** A file ask that names a comment, or a pack's whose kind brings one forward: its comment layer shows it once its pin is placed. */
  onCommentFocus?: (ask: CommentAsk) => void;
  /** The person has a Drive; without one a Drive ask opens nothing. Null
   *  while that is still being read, which holds a Drive ask until it is known. */
  drive: boolean | null;
}

/**
 * What the chat asked the panel to show, acted on as it arrives. A folder
 * from chat points the tree, which stays on screen beside the open file, so
 * nothing has to be closed to honour it. A parent that leaves the target in
 * place re-runs this on every render of it, so the ask is keyed: a target
 * that only shed its path must not re-open a tree the reader has since
 * folded away, only a new ask does.
 */
export function usePanelTarget({
  target, tabs, previews, openFileRef, cancelPending, clearSearch, setTreeOpen, setScopeDir, onTargetHandled,
  onCommentFocus, drive,
}: PanelTargetArgs): void {
  const lastDirAsk = useRef<string | null>(null);
  // Before paint, so a panel opened on an ask first paints on the tab it
  // asked for, not on the listing it then leaves.
  useLayoutEffect(() => {
    if (!target) return;
    switch (target.kind) {
      case 'file': {
        if (target.dir != null) {
          setScopeDir(target.dir);
          const ask = `${target.seq ?? 0}:${target.dir}`;
          if (lastDirAsk.current !== ask) {
            lastDirAsk.current = ask;
            clearSearch();
            setTreeOpen(true);
            // The tree only shows beside a listing tab; a folder asked for
            // over a chart or a tool result has to move off it first. A path
            // in the same ask lands on a file tab of its own.
            if (!target.path) tabs.showListing();
          }
        }
        if (target.path) {
          void openFileRef(target.path, { location: target.location ?? null, pin: !!target.pin });
          if (target.comment) onCommentFocus?.({ kind: 'file', path: target.path, commentId: target.comment });
        }
        onTargetHandled?.(target.seq);
        return;
      }
      case 'preview':
        // The agent published an app: its tab, and a URL fresh enough to load.
        cancelPending();
        tabs.openPreview(target);
        previews.open(target);
        onTargetHandled?.(target.seq);
        return;
      case 'pack': {
        // An ask of a kind this build does not carry opens nothing.
        const kind = packTabKind(target.packKind);
        if (kind) {
          cancelPending();
          tabs.openTab(target.packKind, target.ask);
          const focus = kind.focusOf?.(target.ask);
          if (focus) onCommentFocus?.(focus);
        }
        onTargetHandled?.(target.seq);
        return;
      }
      case 'drive':
        if (drive === null) return;
        if (drive) {
          cancelPending();
          tabs.openDrive(target);
        }
        onTargetHandled?.(target.seq);
        return;
      case 'chat':
        cancelPending();
        tabs.openChat(target);
        onTargetHandled?.(target.seq);
        return;
      case 'tool':
        cancelPending();
        tabs.openTool(target);
        onTargetHandled?.(target.seq);
        return;
      case 'sources':
        cancelPending();
        tabs.openSources(target.messageId);
        onTargetHandled?.(target.seq);
        return;
      case 'message':
        cancelPending();
        tabs.openMessage(target.messageId);
        onTargetHandled?.(target.seq);
        return;
      case 'post': {
        const { kind: _kind, seq, ...spec } = target;
        cancelPending();
        tabs.openPost(spec);
        onTargetHandled?.(seq);
        return;
      }
      case 'postFile': {
        const { kind: _kind, seq, ...spec } = target;
        cancelPending();
        tabs.openPostFile(spec);
        onTargetHandled?.(seq);
        return;
      }
      case 'status':
        cancelPending();
        tabs.openStatus();
        onTargetHandled?.(target.seq);
        return;
      case 'browser':
        if (target.front) cancelPending();
        tabs.openBrowser({ focus: target.front });
        onTargetHandled?.(target.seq);
        return;
      // The entry a memory target names is read by the tab's body, which
      // clears the target once its list has resolved and selected it.
      case 'memory':
        cancelPending();
        tabs.openMemory();
        return;
      default:
        return target satisfies never;
    }
    // Keyed on the ask, and for a Drive ask on the flag too: one that arrived
    // while the flag was still being read (null) runs again once it is known.
  }, [target, target?.kind === 'drive' ? drive : null]); // eslint-disable-line react-hooks/exhaustive-deps
}
