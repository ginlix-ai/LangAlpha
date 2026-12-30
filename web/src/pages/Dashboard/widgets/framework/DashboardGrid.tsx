import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState, type ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import {
  ResponsiveGridLayout,
  type EventCallback,
  type Layout,
  type LayoutItem,
  type ResponsiveLayouts,
} from 'react-grid-layout';
import 'react-grid-layout/css/styles.css';
import { fittedRows } from './widgetFit';
import { WidgetFrame } from './WidgetFrame';
import { WidgetBody } from './WidgetBody';
import { useGridWidth } from './useGridWidth';
import { getWidget } from './WidgetRegistry';
import { reconcileLayouts } from './reconcile';
import { newWidgetId } from './ids';
import {
  BREAKPOINTS_PX,
  BREAKPOINT_KEYS,
  COLS_PER_BP,
  MARGIN_X,
  MARGIN_Y,
  ROW_HEIGHT,
} from './gridConstants';
import type { BreakpointKey, DashboardPrefs, WidgetInstance, RGLItem } from '../types';

interface DashboardGridProps {
  prefs: DashboardPrefs;
  isDefault?: boolean;
  editMode: boolean;
  onChange: (next: DashboardPrefs) => void;
  /** A change the grid makes on its own, not one the reader made: a layout
   *  clamped to its widgets' bounds, a cell fitted to its content. */
  onAdjust: (next: DashboardPrefs) => void;
  onOpenSettings: (id: string) => void;
}

function toLayoutItems(items: RGLItem[], expanded: ReadonlyMap<string, number>): LayoutItem[] {
  return items.map((l) => ({
    i: l.i,
    x: l.x,
    y: l.y,
    w: l.w,
    h: expanded.get(l.i) ?? l.h,
    minW: l.minW,
    minH: expanded.get(l.i) ?? l.minH,
    maxW: l.maxW,
    maxH: expanded.get(l.i) ?? l.maxH,
    static: l.static,
  }));
}

function fromLayout(layout: Layout): RGLItem[] {
  return layout.map((l) => ({
    i: l.i,
    x: l.x,
    y: l.y,
    w: l.w,
    h: l.h,
    minW: l.minW,
    minH: l.minH,
    maxW: l.maxW,
    maxH: l.maxH,
  }));
}

/** The grid names its resize corners itself, in English and all alike, and a
 *  corner of our own would lose the arrow keys. This sits in the cell so that it
 *  mounts with the corner: the grid adds a new widget's cell a render late. */
function ResizeCornerName({ titleKey }: { titleKey: string }) {
  const { t } = useTranslation();
  const ref = useRef<HTMLSpanElement>(null);
  const name = t('dashboard:widgets.frame.resize', { title: t(titleKey) });
  useLayoutEffect(() => {
    ref.current?.parentElement?.querySelector(':scope > .react-resizable-handle')?.setAttribute('aria-label', name);
  }, [name]);
  return <span ref={ref} hidden />;
}

export function DashboardGrid({ prefs, isDefault, editMode, onChange, onAdjust, onOpenSettings }: DashboardGridProps) {
  const [currentBp, setCurrentBp] = useState<BreakpointKey>(prefs.lastBreakpoint ?? 'lg');
  const { width, containerRef } = useGridWidth();

  const reconciled = useMemo(() => reconcileLayouts(prefs.widgets, prefs.layouts), [prefs.widgets, prefs.layouts]);
  const latestPrefsRef = useRef(prefs);
  const latestReconciledRef = useRef(reconciled);
  const latestOnChangeRef = useRef(onChange);
  latestPrefsRef.current = prefs;
  latestReconciledRef.current = reconciled;
  latestOnChangeRef.current = onChange;
  const latestOnAdjustRef = useRef(onAdjust);
  latestOnAdjustRef.current = onAdjust;

  // If reconcile clamped stored widths/heights to new [min, max] bounds,
  // flush the corrected layouts back to prefs so the DB catches up. Without
  // this, cells that violated the caps keep rendering at the stored size
  // next session because RGL only emits onLayoutChange on user interaction.
  //
  // The diff is against reconciled-vs-stored, not a mount-only latch: if a
  // later registry change tightens bounds for an existing widget, reconcile
  // clamps to the new bounds and we write once more. Writes always match
  // `reconciled`, so the comparison becomes stable after the write and the
  // effect stops firing. This avoids the old "one writeback per mount" trap.
  useEffect(() => {
    const needsWrite = BREAKPOINT_KEYS.some((bp) => {
      const stored = prefs.layouts[bp] ?? [];
      const fixed = reconciled[bp] ?? [];
      if (stored.length !== fixed.length) return true;
      return stored.some((s, i) => {
        const f = fixed[i];
        return (
          !f ||
          f.i !== s.i ||
          f.w !== s.w ||
          f.h !== s.h ||
          f.minW !== s.minW ||
          f.minH !== s.minH ||
          f.maxW !== s.maxW ||
          f.maxH !== s.maxH
        );
      });
    });
    if (needsWrite) {
      // Read onAdjust via ref so a new onAdjust identity (parent re-render)
      // doesn't re-fire this effect and risk a loop. The write itself triggers
      // a prefs change, which IS the intended retrigger signal.
      latestOnAdjustRef.current({ ...prefs, layouts: reconciled });
    }
  }, [reconciled, prefs]);

  // An open disclosure changes the visible grid only. Keep it out of every
  // preferences write, including saves triggered by a different widget.
  const [expanded, setExpanded] = useState(() => new Map<string, number>());
  const rglLayouts = useMemo<ResponsiveLayouts<'lg' | 'md'>>(() => {
    return {
      lg: toLayoutItems(reconciled.lg ?? [], expanded),
      md: toLayoutItems(reconciled.md ?? [], expanded),
    };
  }, [reconciled, expanded]);

  // RGL fires onLayoutChange on every drag/resize tick. To keep the heavy work
  // (setState → reconcile → re-render the whole grid) out of the hot path we:
  //   - stash the latest allLayouts during the gesture in a ref
  //   - skip committing while a drag/resize is in progress
  //   - commit once when the gesture stops
  // Programmatic layout changes (add, remove, breakpoint switch) still commit
  // immediately because they pass through onLayoutChange with no in-progress
  // gesture flag set.
  const isGesturingRef = useRef(false);
  const pendingLayoutsRef = useRef<ResponsiveLayouts<'lg' | 'md'> | null>(null);

  const commitLayouts = useCallback(
    (allLayouts: ResponsiveLayouts<'lg' | 'md'>) => {
      const currentPrefs = latestPrefsRef.current;
      const widgetsById = new Map(currentPrefs.widgets.map((w) => [w.id, w]));
      const nextLayouts: Partial<Record<BreakpointKey, RGLItem[]>> = {};
      for (const bp of BREAKPOINT_KEYS) {
        if (!allLayouts[bp]) continue;
        const currentItems = currentPrefs.layouts[bp] ?? latestReconciledRef.current[bp] ?? [];
        const currentById = new Map(currentItems.map((l) => [l.i, l]));
        nextLayouts[bp] = fromLayout(allLayouts[bp] as Layout).map((item) => {
          const widget = widgetsById.get(item.i);
          const def = widget ? getWidget(widget.type) : undefined;
          if (!def?.fitToContent) return item;
          const currentItem = currentById.get(item.i);
          const lockedRows =
            fittedHeightRef.current[item.i] ??
            (typeof currentItem?.h === 'number' ? currentItem.h : undefined);
          if (typeof lockedRows !== 'number') return item;
          return { ...item, h: lockedRows, minH: lockedRows, maxH: lockedRows };
        });
      }
      const nextPrefs = { ...currentPrefs, layouts: nextLayouts, lastBreakpoint: currentBp };
      latestPrefsRef.current = nextPrefs;
      latestOnChangeRef.current(nextPrefs);
    },
    [currentBp]
  );

  const onLayoutChange = useCallback(
    (_current: Layout, allLayouts: ResponsiveLayouts<'lg' | 'md'>) => {
      if (!editMode) return;
      pendingLayoutsRef.current = allLayouts;
      if (isGesturingRef.current) return;
      commitLayouts(allLayouts);
    },
    [editMode, commitLayouts]
  );

  const onDragStart = useCallback(() => {
    isGesturingRef.current = true;
  }, []);
  const onResizeStart = useCallback(() => {
    isGesturingRef.current = true;
  }, []);
  const onDragStop = useCallback(() => {
    isGesturingRef.current = false;
    if (pendingLayoutsRef.current) {
      commitLayouts(pendingLayoutsRef.current);
      pendingLayoutsRef.current = null;
    }
  }, [commitLayouts]);
  const onResizeStop = useCallback<EventCallback>((_layout, _before, _after, _placeholder, event, handle) => {
    // The corner takes focus from a press as well, and its arrow keys resize:
    // left there, the next arrow meant to scroll the page would grow the widget.
    if (event.type !== 'keydown') handle?.blur();
    isGesturingRef.current = false;
    if (pendingLayoutsRef.current) {
      commitLayouts(pendingLayoutsRef.current);
      pendingLayoutsRef.current = null;
    }
  }, [commitLayouts]);

  const onBreakpointChange = useCallback((bp: string) => {
    if (bp === 'lg' || bp === 'md') setCurrentBp(bp as BreakpointKey);
  }, []);

  // Ref-backed stable wrappers. These read the latest prefs/onChange through
  // refs at call time, so the exposed `handleRemove`/`handleDuplicate`
  // identities never change across renders. That stability is what lets the
  // memoized children array (below) return the same React element refs on
  // layout-only prefs updates, so React's reconciler bails out on widget
  // subtrees during fit-height commits.
  const handleRemoveRef = useRef<(id: string) => void>(() => undefined);
  handleRemoveRef.current = (id: string) => {
    const currentPrefs = latestPrefsRef.current;
    const widgets = currentPrefs.widgets.filter((w) => w.id !== id);
    const layouts: Partial<Record<BreakpointKey, RGLItem[]>> = {};
    for (const bp of BREAKPOINT_KEYS) {
      const items = currentPrefs.layouts[bp];
      if (items) layouts[bp] = items.filter((l) => l.i !== id);
    }
    latestOnChangeRef.current({ ...currentPrefs, widgets, layouts });
  };
  const handleRemove = useCallback((id: string) => handleRemoveRef.current(id), []);

  const handleDuplicateRef = useRef<(id: string) => void>(() => undefined);
  handleDuplicateRef.current = (id: string) => {
    const currentPrefs = latestPrefsRef.current;
    const source = currentPrefs.widgets.find((w) => w.id === id);
    if (!source) return;
    const def = getWidget(source.type);
    if (!def || def.singleton) return;
    const newId = newWidgetId();
    const clone: WidgetInstance = {
      id: newId,
      type: source.type,
      config: { ...(source.config as object) },
    };
    const layouts: Partial<Record<BreakpointKey, RGLItem[]>> = {};
    for (const bp of BREAKPOINT_KEYS) {
      const items = currentPrefs.layouts[bp] ?? [];
      const src = items.find((l) => l.i === id);
      const maxY = items.reduce((m, l) => Math.max(m, l.y + l.h), 0);
      layouts[bp] = [
        ...items,
        {
          i: newId,
          x: 0,
          y: maxY,
          w: src?.w ?? def.defaultSize.w,
          h: src?.h ?? def.defaultSize.h,
          minW: def.minSize.w,
          minH: def.minSize.h,
          maxW: def.maxSize?.w,
          maxH: def.maxSize?.h,
        },
      ];
    }
    latestOnChangeRef.current({ ...currentPrefs, widgets: [...currentPrefs.widgets, clone], layouts });
  };
  const handleDuplicate = useCallback((id: string) => handleDuplicateRef.current(id), []);

  // Map of the last-reported content-driven row count per widget, so we don't
  // write identical layouts on every ResizeObserver tick.
  const fittedHeightRef = useRef<Record<string, number>>({});

  // Per-widget callbacks are built once per widget id and reused across renders,
  // so WidgetFrame and the widget Component don't see fresh function identities
  // every parent render. Internally they forward through refs to the latest
  // fitHeight/updateConfig closures.
  const fitHeightRef = useRef<(id: string, totalCellPx: number, transient: boolean) => void>(() => undefined);
  const updateConfigRef = useRef<(id: string, patch: Partial<unknown>) => void>(() => undefined);
  const callbackCacheRef = useRef<
    Map<
      string,
      {
        onFitHeight: (totalCellPx: number, transient: boolean) => void;
        updateConfig: (patch: Partial<unknown>) => void;
      }
    >
  >(new Map());

  const getWidgetCallbacks = useCallback((id: string) => {
    const cache = callbackCacheRef.current;
    let entry = cache.get(id);
    if (!entry) {
      entry = {
        onFitHeight: (px, transient) => fitHeightRef.current(id, px, transient),
        updateConfig: (patch: Partial<unknown>) => updateConfigRef.current(id, patch),
      };
      cache.set(id, entry);
    }
    return entry;
  }, []);
  // Prune cache entries for widgets that no longer exist.
  useEffect(() => {
    const alive = new Set(prefs.widgets.map((w) => w.id));
    for (const key of callbackCacheRef.current.keys()) {
      if (!alive.has(key)) callbackCacheRef.current.delete(key);
    }
  }, [prefs.widgets]);

  updateConfigRef.current = (id: string, patch: Partial<unknown>) => {
    const currentPrefs = latestPrefsRef.current;
    const widgets = currentPrefs.widgets.map((w) =>
      w.id === id ? { ...w, config: { ...(w.config as object), ...(patch as object) } } : w
    );
    latestOnChangeRef.current({ ...currentPrefs, widgets });
  };

  fitHeightRef.current = (id, totalCellPx, transient) => {
    const currentPrefs = latestPrefsRef.current;
    const widget = currentPrefs.widgets.find((w) => w.id === id);
    if (!widget) return;
    const def = getWidget(widget.type);
    if (!def) return;
    const targetRows = fittedRows(def, totalCellPx);
    if (transient) {
      if (expanded.get(id) !== targetRows) setExpanded((prev) => new Map(prev).set(id, targetRows));
      return;
    }
    if (expanded.has(id)) {
      setExpanded((prev) => {
        const next = new Map(prev);
        next.delete(id);
        return next;
      });
    }
    if (fittedHeightRef.current[id] === targetRows) return;
    fittedHeightRef.current[id] = targetRows;

    // Gesture-gate the commit. Fit widgets reflow their content as the user
    // drags a resize handle (text wraps narrower → taller), so this callback
    // fires many times mid-gesture. Non-fit widgets' layout updates are
    // already deferred via pendingLayoutsRef; mirroring that here keeps the
    // grid from cascading a setState on every row-quantum crossing during a
    // live drag/resize. commitLayouts reads fittedHeightRef on gesture stop,
    // so the latest measurement is applied naturally as part of the flush.
    if (isGesturingRef.current) return;

    const nextLayouts: Partial<Record<BreakpointKey, RGLItem[]>> = {};
    let changed = false;
    for (const bp of BREAKPOINT_KEYS) {
      const items = currentPrefs.layouts[bp] ?? latestReconciledRef.current[bp] ?? [];
      nextLayouts[bp] = items.map((l) => {
        if (l.i !== id) return l;
        // Lock vertical resize to the measured content height. Width stays
        // user-resizable.
        if (l.h === targetRows && l.minH === targetRows && l.maxH === targetRows) return l;
        changed = true;
        return { ...l, h: targetRows, minH: targetRows, maxH: targetRows };
      });
    }
    if (changed) {
      const nextPrefs = { ...currentPrefs, layouts: nextLayouts };
      latestPrefsRef.current = nextPrefs;
      latestOnAdjustRef.current(nextPrefs);
    }
  };

  // Two-tier memoization. The widget bodies (Suspense + Component) depend
  // only on prefs.widgets — edit mode is handled entirely at the framework
  // level (WidgetFrame chrome + RGL drag/resize config), not plumbed into
  // widgets, so the heavy subtrees stay mounted/idle across edit-mode
  // toggles. The outer children array wraps each body in a WidgetFrame that
  // does depend on editMode; toggling only recomputes the chrome.
  //
  // On a layout-only prefs update (fit-height commits during drawer
  // expansion), both memos bail — React's reconciler sees the same element
  // refs and skips every widget subtree. Per-commit cost drops from
  // "re-render 20 widget subtrees (~15-40ms)" to RGL's wrapper reposition
  // (~1-3ms), which is what lets the immediate-growth-commit path track
  // content smoothly during expansion.
  const widgetBodies = useMemo(
    () =>
      prefs.widgets.map((instance) => {
        const def = getWidget(instance.type);
        const cb = getWidgetCallbacks(instance.id);
        if (!def) {
          return { id: instance.id, instance, def: null, cb, body: null as ReactNode };
        }
        return {
          id: instance.id,
          instance,
          def,
          cb,
          body: <WidgetBody definition={def} instance={instance} updateConfig={cb.updateConfig} /> as ReactNode,
        };
      }),
    [prefs.widgets, getWidgetCallbacks]
  );

  const widgetChildren = useMemo(
    () =>
      widgetBodies.map(({ id, instance, def, cb, body }) => {
        if (!def || !body) return <div key={id} />;
        return (
          <div key={id}>
            <WidgetFrame
              definition={def}
              instance={instance}
              editMode={editMode}
              rememberSize={isDefault ? 'grid' : undefined}
              onRemove={handleRemove}
              onDuplicate={handleDuplicate}
              onOpenSettings={onOpenSettings}
              onFitHeight={cb.onFitHeight}
            >
              {body}
            </WidgetFrame>
            {editMode && <ResizeCornerName titleKey={def.cardTitleKey ?? def.titleKey} />}
          </div>
        );
      }),
    [widgetBodies, isDefault, editMode, handleRemove, handleDuplicate, onOpenSettings]
  );

  return (
    <div ref={containerRef} className="widget-grid-container">
      {width > 0 && (
        <ResponsiveGridLayout
          width={width}
          className={`widget-grid ${editMode ? 'widget-grid--edit' : ''}`}
          layouts={rglLayouts}
          breakpoints={BREAKPOINTS_PX}
          cols={COLS_PER_BP}
          rowHeight={ROW_HEIGHT}
          margin={[MARGIN_X, MARGIN_Y]}
          containerPadding={[0, 0]}
          dragConfig={{
            enabled: editMode,
            handle: '.widget-drag-handle',
            cancel: '.widget-drag-cancel, .react-resizable-handle',
          }}
          resizeConfig={{ enabled: editMode }}
          onLayoutChange={onLayoutChange}
          onDragStart={onDragStart}
          onDragStop={onDragStop}
          onResizeStart={onResizeStart}
          onResizeStop={onResizeStop}
          onBreakpointChange={onBreakpointChange}
        >
          {widgetChildren}
        </ResponsiveGridLayout>
      )}
    </div>
  );
}
