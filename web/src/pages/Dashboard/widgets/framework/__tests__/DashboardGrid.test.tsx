import React from 'react';
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { act, render } from '@testing-library/react';
import { DashboardGrid } from '../DashboardGrid';
import { registerWidget } from '../WidgetRegistry';
import type { DashboardPrefs } from '../../types';

let latestGridProps: {
  layouts: DashboardPrefs['layouts'];
  onLayoutChange?: (current: any, allLayouts: any) => void;
} | null = null;

const fitHeightById = new Map<string, (px: number, transient?: boolean) => void>();

vi.mock('react-grid-layout', () => ({
  ResponsiveGridLayout: (props: any) => {
    latestGridProps = props;
    return <div data-testid="mock-rgl">{props.children}</div>;
  },
}));

vi.mock('../useGridWidth', () => ({
  useGridWidth: () => ({ width: 1280, containerRef: { current: null } }),
}));

vi.mock('../WidgetFrame', () => ({
  WidgetFrame: ({ instance, onFitHeight, children }: any) => {
    if (onFitHeight) fitHeightById.set(instance.id, onFitHeight);
    return <div data-testid={`frame-${instance.id}`}>{children}</div>;
  },
}));

function TestWidget() {
  return <div>test widget</div>;
}

registerWidget({
  type: 'test.fit-height',
  titleKey: 'test.fit-height.title',
  category: 'intel',
  icon: (() => null) as any,
  component: TestWidget,
  defaultConfig: {},
  defaultSize: { w: 8, h: 18 },
  minSize: { w: 4, h: 15 },
  maxSize: { w: 12, h: 44 },
  fitToContent: true,
});

function makePrefs(): DashboardPrefs {
  return {
    version: 2,
    widgets: [{ id: 'widget-1', type: 'test.fit-height', config: {} }],
    layouts: {
      lg: [{ i: 'widget-1', x: 0, y: 0, w: 8, h: 18, minW: 4, minH: 18, maxW: 12, maxH: 18 }],
      md: [{ i: 'widget-1', x: 0, y: 0, w: 8, h: 18, minW: 4, minH: 18, maxW: 12, maxH: 18 }],
    },
  };
}

describe('DashboardGrid fit-to-content height locking', () => {
  beforeEach(() => {
    latestGridProps = null;
    fitHeightById.clear();
  });

  it('expands a disclosure without saving its temporary height during another edit', () => {
    const onChange = vi.fn();
    const onAdjust = vi.fn();
    render(
      <DashboardGrid prefs={makePrefs()} editMode onChange={onChange} onAdjust={onAdjust} onOpenSettings={() => {}} />
    );
    const fit = fitHeightById.get('widget-1')!;
    act(() => fit(462, true));
    expect(latestGridProps?.layouts.lg?.[0].h).toBe(20);
    expect(onAdjust).not.toHaveBeenCalled();

    latestGridProps?.onLayoutChange?.([], latestGridProps.layouts);
    expect(onChange.mock.calls[0][0].layouts.lg[0].h).toBe(18);
    act(() => fit(416, false));
    expect(latestGridProps?.layouts.lg?.[0].h).toBe(18);
  });

  it('preserves the fitted height when RGL emits a stale onLayoutChange height during a width drag', () => {
    const onChange = vi.fn();
    const onAdjust = vi.fn();

    render(
      <DashboardGrid
        prefs={makePrefs()}
        editMode
        onChange={onChange}
        onAdjust={onAdjust}
        onOpenSettings={() => {}}
      />
    );

    // A fit is the grid's own change; the drag after it is the reader's.
    fitHeightById.get('widget-1')?.(462);

    expect(onAdjust).toHaveBeenCalledTimes(1);
    expect(onAdjust.mock.calls[0][0].layouts.lg[0]).toMatchObject({ w: 8, h: 20, minH: 20, maxH: 20 });
    expect(onChange).not.toHaveBeenCalled();

    latestGridProps?.onLayoutChange?.([], {
      lg: [{ i: 'widget-1', x: 0, y: 0, w: 5, h: 18, minW: 4, minH: 18, maxW: 12, maxH: 18 }],
      md: [{ i: 'widget-1', x: 0, y: 0, w: 5, h: 18, minW: 4, minH: 18, maxW: 12, maxH: 18 }],
    });

    expect(onChange).toHaveBeenCalledTimes(1);
    expect(onChange.mock.calls[0][0].layouts.lg[0]).toMatchObject({ w: 5, h: 20, minH: 20, maxH: 20 });
  });
});
