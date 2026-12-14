import { readLastShape } from '@/lib/lastShape';
import { defaultLayout } from '../presets';
import type { WidgetDefinition, WidgetInstance } from '../types';
import { getWidget } from './WidgetRegistry';
import { clamp, FIT_PADDING_PX, MARGIN_Y, ROW_HEIGHT } from './gridConstants';

export function fittedRows(def: WidgetDefinition, height: number) {
  const rows = Math.ceil((height + FIT_PADDING_PX + MARGIN_Y) / (ROW_HEIGHT + MARGIN_Y));
  return clamp(rows, def.minSize.h, def.maxSize?.h);
}

export function fitKey(layout: 'grid' | 'stack', def: WidgetDefinition, widget: WidgetInstance) {
  if (!def.rememberHeight) return null;
  // Identical widgets share one size even after a preset assigns new ids.
  const key = `dashboard:${layout}.height.${def.type}`;
  return def.rememberHeight === true ? key : `${key}.${def.rememberHeight(widget.config)}`;
}

/** Only the built-in grid needs hints. A saved grid has its own fitted rows. */
export function initialGrid() {
  const layout = defaultLayout();
  for (const widget of layout.widgets) {
    const def = getWidget(widget.type);
    if (!def) continue;
    const key = fitKey('grid', def, widget);
    if (!key) continue;
    const height = readLastShape(key);
    if (!height) continue;
    for (const cells of Object.values(layout.layouts)) {
      const cell = cells.find((item) => item.i === widget.id);
      if (cell) cell.h = fittedRows(def, height);
    }
  }
  return layout;
}

/**
 * A loading or failed widget keeps its last size. A temporary expansion fits
 * live, but must not change the height the next visit will reserve.
 */
export function observeWidgetFit(
  inner: HTMLElement,
  body: HTMLElement,
  card: HTMLElement,
  onFit: (height: number, transient: boolean) => void,
) {
  let lastHeight = 0;
  let lastTransient = false;
  let shrink: number | undefined;
  let waiting: MutationObserver | undefined;

  function commit(height: number) {
    const transient = !!inner.querySelector('[data-fit-transient]');
    if (height <= 0 || (height === lastHeight && transient === lastTransient)) return;
    lastHeight = height;
    lastTransient = transient;
    onFit(height, transient);
  }

  function report() {
    window.clearTimeout(shrink);
    // Lifting a hold need not resize anything. Observe mutations only while
    // waiting, so a streaming widget never measures on every text change.
    if (inner.querySelector('[data-fit-hold], [data-fit-error]')) {
      if (!waiting) {
        waiting = new MutationObserver(report);
        waiting.observe(inner, { subtree: true, childList: true, attributeFilter: ['data-fit-hold', 'data-fit-error'] });
      }
      return;
    }
    waiting?.disconnect();
    waiting = undefined;
    // The card minus the body is its chrome, including the header and border.
    const style = window.getComputedStyle(body);
    const padding = (parseFloat(style.paddingTop) || 0) + (parseFloat(style.paddingBottom) || 0);
    const height = inner.offsetHeight + padding + card.offsetHeight - body.offsetHeight;
    // Follow growth immediately. Let an animated collapse settle before
    // shortening the cell, so it never clips the departing content.
    if (height < lastHeight) shrink = window.setTimeout(() => commit(height), 120);
    else commit(height);
  }

  report();
  const observer = new ResizeObserver(report);
  observer.observe(inner);
  observer.observe(body);
  return () => {
    observer.disconnect();
    waiting?.disconnect();
    window.clearTimeout(shrink);
  };
}
