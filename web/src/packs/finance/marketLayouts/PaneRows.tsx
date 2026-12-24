import type { ReactNode, RefObject } from 'react';
import { useTranslation } from 'react-i18next';
import { moveDivider, rowTemplates } from './paneSizing';
import { usePaneRows, type Rows } from './usePaneRows';

export function PaneRows({ identity, grid, count, children, panels, container }: {
  identity?: string; grid: boolean; count: number; children: ReactNode; panels?: ReactNode[];
  container: RefObject<HTMLDivElement | null>;
}) {
  const { t } = useTranslation();
  const { rows, drag, setRows, commit } = usePaneRows(container, identity, grid, count, panels?.length ?? 0);

  function resize(start: Rows, i: number, delta: number, save: boolean) {
    const current = start.heights ?? start.defaults;
    const heights = moveDivider(current, start.min, i, delta);
    if (heights === current) setRows(start);
    else if (save) commit({ ...start, heights });
    else setRows({ ...start, heights });
  }

  function reset(start: Rows) {
    commit({ ...start, heights: undefined });
  }

  const dividers = rows && (rows.heights ?? rows.defaults).slice(0, -1).map((height, i) => {
    const row = i < rows.charts - 1 ? i + 1 : i - rows.charts + 2;
    const next = (rows.heights ?? rows.defaults)[i + 1];
    const label = t('marketView:layouts.resizePanes', { number: i + 1 });
    return <div key={i} className="pane-divider tap-target" style={{ gridRow: `${row} / ${row + 1}` }}
      data-html2canvas-ignore="true" tabIndex={0} role="separator" aria-orientation="horizontal"
      title={label} aria-label={label} aria-valuemin={rows.min[i]} aria-valuenow={Math.round(height)}
      aria-valuemax={Math.round(height + next - rows.min[i + 1])}
      onPointerDown={e => {
        if (e.button !== 0 || !e.isPrimary) return;
        e.preventDefault();
        e.currentTarget.setPointerCapture(e.pointerId);
        drag.current = { id: e.pointerId, y: e.clientY, start: rows };
      }}
      onPointerMove={e => {
        const d = drag.current;
        if (d?.id === e.pointerId) resize(d.start, i, e.clientY - d.y, false);
      }}
      onPointerUp={e => {
        const d = drag.current;
        if (d?.id !== e.pointerId) return;
        drag.current = null;
        resize(d.start, i, e.clientY - d.y, true);
      }}
      onLostPointerCapture={e => {
        if (drag.current?.id !== e.pointerId) return;
        setRows(drag.current.start);
        drag.current = null;
      }}
      onDoubleClick={() => reset(rows)}
      onKeyDown={e => {
        if (e.key === 'ArrowUp' || e.key === 'ArrowDown') {
          e.preventDefault();
          resize(rows, i, e.key === 'ArrowUp' ? -16 : 16, true);
        } else if (e.key === 'Enter') reset(rows);
      }}
    />;
  });
  const tracks = rows?.heights && rowTemplates(rows, rows.heights);
  const splitAt = (rows?.charts ?? 1) - 1;
  return (
    <div ref={container} className={panels ? 'history-split' : 'layout-fill'} style={{ gridTemplateRows: tracks?.outer }}>
      <div className={grid ? 'layout-panes layout-grid' : 'layout-panes'}
        style={tracks ? { gridTemplateRows: tracks.inner, '--pane-min': '0px' } as React.CSSProperties : undefined}>
        {children}
        {dividers?.slice(0, splitAt)}
      </div>
      {panels}
      {dividers?.slice(splitAt)}
    </div>
  );
}
