import { useLayoutEffect, useRef, useState, type RefObject } from 'react';
import { userLocalStorage, useStorageUser } from '@/lib/userStorage';
import { fitRows, parseHeights, rowGeometry, type RowGeometry } from './paneSizing';

export type Rows = RowGeometry & { key: string; heights?: number[] };

// Two adjacent cells can share a row. Read their actual positions so CSS
// remains the sole owner of the mobile breakpoints and initial proportions.
function rowHeights(parent: HTMLElement, selector: string) {
  const rows = new Map<number, number>();
  for (const cell of parent.querySelectorAll(selector)) {
    const { top, height } = cell.getBoundingClientRect();
    rows.set(top, height);
  }
  return Array.from(rows.values());
}

function measure(root: HTMLDivElement) {
  const grid = root.firstElementChild as HTMLElement;
  // Only release our own overrides while measuring the natural tracks.
  const outer = root.style.gridTemplateRows;
  const inner = grid.style.gridTemplateRows;
  const min = grid.style.getPropertyValue('--pane-min');
  try {
    if (outer) root.style.removeProperty('grid-template-rows');
    if (inner) grid.style.removeProperty('grid-template-rows');
    if (min) grid.style.removeProperty('--pane-min');
    const charts = rowHeights(grid, ':scope > .layout-pane');
    const panels = rowHeights(root, ':scope > .market-panel-frame');
    const panelMin = parseFloat(getComputedStyle(root).getPropertyValue('--history-row-min')) || 260;
    return rowGeometry(charts, panels, panelMin, parseFloat(getComputedStyle(grid).rowGap) || 0);
  } finally {
    if (outer) root.style.gridTemplateRows = outer;
    if (inner) grid.style.gridTemplateRows = inner;
    if (min) grid.style.setProperty('--pane-min', min);
  }
}

export function usePaneRows(container: RefObject<HTMLDivElement | null>, identity: string | undefined,
  grid: boolean, count: number, panelCount: number) {
  const user = useStorageUser();
  const drag = useRef<{ id: number; y: number; start: Rows } | null>(null);
  const [rows, setRows] = useState<Rows>();
  const preference = useRef<{ key: string; heights?: number[] } | null>(null);

  useLayoutEffect(() => {
    const root = container.current;
    if (!root || !identity || count + panelCount < 2) return;
    preference.current = null;
    const observer = new ResizeObserver(() => {
      drag.current = null;
      const geometry = measure(root);
      if (!geometry) return setRows(undefined);
      const { charts, defaults } = geometry;
      const key = 'market-chart:heights:' + identity + ':' + charts + ':' + (defaults.length - charts);
      if (preference.current?.key !== key) {
        preference.current = { key, heights: parseHeights(userLocalStorage.getItem(key), defaults.length) };
      }
      setRows({ ...geometry, key, heights: fitRows(geometry, preference.current.heights) });
    });
    observer.observe(panelCount ? root : root.firstElementChild!);
    return () => observer.disconnect();
  }, [container, count, grid, identity, panelCount, user]);

  function commit(next: Rows) {
    const { key, heights } = next;
    if (heights) userLocalStorage.setItem(key, heights.join(','));
    else userLocalStorage.removeItem(key);
    preference.current = { key, heights };
    setRows(next);
  }

  return { rows: identity && count + panelCount > 1 ? rows : undefined, setRows, drag, commit };
}
