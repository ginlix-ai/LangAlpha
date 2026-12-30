import { createRef } from 'react';
import { describe, it, expect, vi } from 'vitest';
import { fireEvent, render, screen } from '@testing-library/react';
import { DashboardGrid } from '../DashboardGrid';
import { registerWidget } from '../WidgetRegistry';
import type { DashboardPrefs } from '../../types';

// The grid package itself is real here: these are about the corner it draws.
const containerRef = createRef<HTMLDivElement>();
vi.mock('../useGridWidth', () => ({ useGridWidth: () => ({ width: 1280, containerRef }) }));
vi.mock('../WidgetFrame', () => ({ WidgetFrame: () => <div /> }));

for (const name of ['alpha', 'beta']) {
  registerWidget({
    type: `test.${name}`,
    titleKey: name,
    category: 'intel',
    icon: (() => null) as never,
    component: () => null,
    defaultConfig: {},
    defaultSize: { w: 6, h: 18 },
    minSize: { w: 4, h: 15 },
    maxSize: { w: 12, h: 44 },
  });
}

const item = (i: string, x: number) => ({ i, x, y: 0, w: 6, h: 18, minW: 4, minH: 15, maxW: 12, maxH: 44 });
const layout = [item('a', 0), item('b', 6)];
const prefs: DashboardPrefs = {
  version: 2,
  widgets: [
    { id: 'a', type: 'test.alpha', config: {} },
    { id: 'b', type: 'test.beta', config: {} },
  ],
  layouts: { lg: layout, md: layout },
};

function renderGrid(editMode = true) {
  const onChange = vi.fn();
  render(<DashboardGrid prefs={prefs} editMode={editMode} onChange={onChange} onAdjust={() => {}} onOpenSettings={() => {}} />);
  return onChange;
}

const cornerNames = () => screen.getAllByRole('slider').map((corner) => corner.getAttribute('aria-label'));

/** A grid whose saves come back as its prefs, with callbacks that keep their
 *  identity as the dashboard's do: new ones each render would redraw every cell. */
function renderLive(onChange = vi.fn()) {
  const openSettings = () => {};
  const save = (next: DashboardPrefs) => { onChange(next); show(next); };
  const grid = (current: DashboardPrefs) => (
    <DashboardGrid prefs={current} editMode onChange={save} onAdjust={show} onOpenSettings={openSettings} />
  );
  function show(next: DashboardPrefs) { rerender(grid(next)); }
  const { rerender } = render(grid(prefs));
  return { show, onChange };
}

describe('DashboardGrid resize corners', () => {
  it('names each corner after its widget, once editing starts', () => {
    const { rerender } = render(<DashboardGrid prefs={prefs} editMode={false} onChange={() => {}} onAdjust={() => {}} onOpenSettings={() => {}} />);
    expect(screen.queryAllByRole('slider')).toHaveLength(0);
    rerender(<DashboardGrid prefs={prefs} editMode onChange={() => {}} onAdjust={() => {}} onOpenSettings={() => {}} />);
    expect(cornerNames()).toEqual(['Resize alpha', 'Resize beta']);
  });

  it('names the corner of a widget that arrives during editing', () => {
    const { show } = renderLive();
    const added = { ...item('c', 0), y: 18 };
    show({
      ...prefs,
      widgets: [...prefs.widgets, { id: 'c', type: 'test.alpha', config: {} }],
      layouts: { lg: [...layout, added], md: [...layout, added] },
    });
    expect(cornerNames()).toEqual(['Resize alpha', 'Resize beta', 'Resize alpha']);
    // A preset replaces every widget at once.
    show({
      ...prefs,
      widgets: [{ id: 'd', type: 'test.beta', config: {} }],
      layouts: { lg: [item('d', 0)], md: [item('d', 0)] },
    });
    expect(cornerNames()).toEqual(['Resize beta']);
  });

  it('resizes with the arrow keys and keeps focus on the corner', () => {
    const onChange = renderGrid();
    const corner = screen.getByRole('slider', { name: 'Resize alpha' });
    corner.focus();
    fireEvent.keyDown(corner, { key: 'ArrowDown' });
    expect(onChange.mock.lastCall?.[0].layouts.lg[0]).toMatchObject({ i: 'a', w: 6, h: 19 });
    expect(corner).toHaveFocus();
  });

  it('gives focus back after a mouse resize, so the arrows scroll the page', () => {
    renderGrid();
    const corner = screen.getByRole('slider', { name: 'Resize alpha' });
    corner.focus();
    fireEvent.mouseDown(corner, { button: 0, clientX: 600, clientY: 400 });
    fireEvent.mouseMove(document, { clientX: 600, clientY: 460 });
    fireEvent.mouseUp(document, { clientX: 600, clientY: 460 });
    expect(corner).not.toHaveFocus();
  });
});
