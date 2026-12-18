import { useCallback, useEffect, useRef, useState } from 'react';
import { clampPanelWidth } from '@/lib/panelUtils';

/** Fits a panel width wanted to the container it shares a row with. */
export type FitPanelWidth = (desired: number, containerWidth: number) => number;

/**
 * The file panel's width beside a view that is not a thread (the workspace's
 * page, a group chat): the row it shares, measured as it changes, and the
 * divider's drag. A thread's panel keeps widths per kind of tab across visits
 * (`useRightPanel`); these hold one width for the mount.
 */
export function useSidePanelWidth(initial: number, { fit = clampPanelWidth, track = false }: {
  fit?: FitPanelWidth;
  /** Render with the row's width as it changes (`containerWidth`); else it is read only when needed. */
  track?: boolean;
} = {}) {
  const [width, setWidth] = useState(initial);
  const [dragging, setDragging] = useState(false);
  const draggingRef = useRef(false);
  // Armed for the duration of a divider drag; unmount mid-drag would otherwise
  // strand document listeners and app-wide col-resize/no-select body styles.
  const dragCleanupRef = useRef<(() => void) | null>(null);
  useEffect(() => () => dragCleanupRef.current?.(), []);
  const containerRef = useRef<HTMLDivElement>(null);
  const containerWidthRef = useRef(0);
  const [containerWidth, setContainerWidth] = useState(0);

  useEffect(() => {
    const el = containerRef.current;
    if (!el) return;
    const observer = new ResizeObserver((entries: ResizeObserverEntry[]) => {
      containerWidthRef.current = entries[0].contentRect.width;
      if (track) setContainerWidth(entries[0].contentRect.width);
    });
    observer.observe(el);
    return () => observer.disconnect();
  }, [track]);

  // Measured at the moment it opens when the observer has not reported yet:
  // a ?file= link opens the panel from the first commit's effects, before it does.
  const fitWidth = useCallback(
    (desired: number) => fit(desired, containerWidthRef.current || containerRef.current?.offsetWidth || window.innerWidth),
    [fit],
  );

  const onDividerMouseDown = useCallback((e: React.MouseEvent) => {
    e.preventDefault();
    draggingRef.current = true;
    setDragging(true);
    const startX = e.clientX;
    const startWidth = width;

    const onMouseMove = (moveEvent: MouseEvent) => {
      if (!draggingRef.current) return;
      const delta = startX - moveEvent.clientX;
      const containerW = containerWidthRef.current > 0 ? containerWidthRef.current : window.innerWidth;
      setWidth(fit(startWidth + delta, containerW));
    };

    // Hoisted declarations: teardown and onMouseUp reference each other.
    function teardown() {
      dragCleanupRef.current = null;
      draggingRef.current = false;
      document.removeEventListener('mousemove', onMouseMove);
      document.removeEventListener('mouseup', onMouseUp);
      document.body.style.cursor = '';
      document.body.style.userSelect = '';
    }

    function onMouseUp() {
      setDragging(false);
      teardown();
    }

    document.body.style.cursor = 'col-resize';
    document.body.style.userSelect = 'none';
    document.addEventListener('mousemove', onMouseMove);
    document.addEventListener('mouseup', onMouseUp);
    dragCleanupRef.current = teardown;
  }, [width, fit]);

  return {
    width,
    setWidth,
    dragging,
    /** The row the panel shares, measured. */
    containerRef,
    /** Its last measured width while `track`; 0 until the first report. */
    containerWidth,
    fitWidth,
    onDividerMouseDown,
  };
}
