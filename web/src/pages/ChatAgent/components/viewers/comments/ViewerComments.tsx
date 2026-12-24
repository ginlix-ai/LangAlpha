import { Suspense, useEffect, useMemo, useState } from 'react';
import { createPortal } from 'react-dom';
import { LazyCommentLayer } from '../html/comments/lazyCommentLayer';
import { useCommentSurface } from '../html/comments/commentSurface';
import type { CommentUi } from '../html/comments/useCommentUi';
import type { ArtifactCommentAnchor } from '@/types/artifacts';
import { useProvidedCommentStore, type CommentPlace } from '../html/comments/commentStore';
import type { SpotStrategy } from './spotStrategy';
import type { ViewerPageOptions } from './viewerPage';
import { useViewerPage } from './useViewerPage';
import type { PictureAttacher, Pictured, PictureWriter } from './region/regionPictures';

/**
 * The comments on a file a viewer in the app draws, or on a chart: what they
 * are on, as the tab holds it, where, and the controls its tab holds.
 */
export interface ViewerCommentsTarget extends CommentPlace {
  workspaceId: string;
  tabId: string;
  ui: CommentUi;
  /** The tab is in front of an active panel: keys and asks are its. */
  active: boolean;
  /**
   * The live file's hash where the surface holds it (a Drive file's
   * `sha256`), stored with a new comment; left out, a workspace file's is
   * asked of its computer.
   */
  fileSha?: string | null;
}

/**
 * The comment layer over a viewer drawn in the app: the same layer a framed
 * HTML file has, answered from here (`ViewerPage`) rather than from a page's
 * bridge. Drawn beside the viewer's scroll viewport, in its parent, so it
 * covers the viewport's box without scrolling with the content, as the layer
 * over a frame does; the parent is the viewport's positioned box.
 */
export function ViewerComments({ scroller, content, strategy, target, modeHint, touchHint, title, pictures = null, attached = null, keepSpotClear, openOther }: {
  scroller: HTMLElement | null;
  content: HTMLElement | null;
  strategy: SpotStrategy | null;
  target: ViewerCommentsTarget;
  /** What a click picks in this viewer, said while the mode is on. */
  modeHint: string;
  /** What a tap picks here, said in its place on a touch screen, where a drag scrolls. */
  touchHint: string;
  title?: ViewerPageOptions['title'];
  /**
   * Writes a box's picture for the agent as its comment is saved; left out
   * where boxes are not drawn.
   */
  pictures?: PictureWriter | null;
  /**
   * Makes the same pictures to go with the comment itself, on a surface with
   * no folder to write one in (`CommentSurface.pictures`); left out, a box
   * there goes without one.
   */
  attached?: PictureAttacher | null;
  /** A comment's box opens over or under its spot, so what was boxed stays in view. */
  keepSpotClear?: boolean;
  /** Shows a comment on another of a chart's timeframes (`CommentLayer`). */
  openOther?: (path: string, commentId: string) => void;
}) {
  const { bridge, view: pageView, pickWords, holdsWords } = useViewerPage({ scroller, content, strategy, path: target.path, title });
  const { workspaceId, path } = target;
  const withComment = useCommentSurface().pictures === 'comment';
  // A store that keeps no pictures (a group chat's) is handed the anchor alone.
  const drawn = useProvidedCommentStore()?.pictures ?? true;
  const beforeSave = useMemo((): ((anchor: ArtifactCommentAnchor) => Promise<Pictured>) | undefined => {
    if (!drawn) return undefined;
    if (withComment) return attached ? async (anchor) => ({ anchor, pictures: await attached(anchor) }) : undefined;
    return pictures ? async (anchor) => ({ anchor: await pictures(anchor, { workspaceId, path }) }) : undefined;
  }, [workspaceId, path, pictures, attached, withComment, drawn]);
  const insets = useScrollBars(scroller);
  const host = scroller?.parentElement;
  if (!host) return null;
  return createPortal(
    // Its own boundary: the layer's chunk loading must not hide the file.
    <Suspense fallback={null}>
      <LazyCommentLayer
        tabId={target.tabId}
        workspaceId={target.workspaceId}
        target={target}
        bridge={bridge}
        view={pageView}
        active={target.active}
        ui={target.ui}
        modeHint={modeHint}
        touchHint={touchHint}
        insets={insets}
        pickWords={pickWords}
        holdsWords={holdsWords}
        beforeSave={beforeSave}
        fileSha={target.fileSha}
        keepSpotClear={keepSpotClear}
        openOther={openOther}
      />
    </Suspense>,
    host,
  );
}

/** The room the viewport's own scroll bars take at its foot and right edge, which nothing drawn over it should cover. */
function useScrollBars(scroller: HTMLElement | null): { bottom: number; right: number } | null {
  const [bars, setBars] = useState<{ bottom: number; right: number } | null>(null);
  useEffect(() => {
    if (!scroller) return undefined;
    const measure = () => {
      const style = getComputedStyle(scroller);
      const bottom = Math.max(0, scroller.offsetHeight - scroller.clientHeight - parseFloat(style.borderTopWidth) - parseFloat(style.borderBottomWidth));
      const right = Math.max(0, scroller.offsetWidth - scroller.clientWidth - parseFloat(style.borderLeftWidth) - parseFloat(style.borderRightWidth));
      setBars((was) => (was && was.bottom === bottom && was.right === right ? was : { bottom, right }));
    };
    measure();
    if (typeof ResizeObserver === 'undefined') return undefined;
    const sizes = new ResizeObserver(measure);
    sizes.observe(scroller);
    if (scroller.firstElementChild) sizes.observe(scroller.firstElementChild);
    return () => sizes.disconnect();
  }, [scroller]);
  return bars;
}
