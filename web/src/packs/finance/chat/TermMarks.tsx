import React from 'react';
import { Sparkline } from '@/components/charts/Sparkline';
import { TickerLogo } from '@/components/TickerLogo';
import { MoveMark } from '@/components/ui/move-mark';
import { percentMove } from '@/lib/priceMove';

/** The instrument's logo where a frame's title leads with one (`TermCard`'s and `TermPanelHead`'s `logo`). */
export function TermLogo({ symbol }: { symbol: string | null | undefined }): React.ReactElement | null {
  return symbol ? <TickerLogo symbol={symbol} className="term-title-logo" /> : null;
}

/**
 * A move with its direction drawn: ▲ 1.70%, ▼ 0.24%, · 0.00%. The figure is
 * unsigned beside an arrow, since the arrow already says which way.
 * `children` replaces the default percent text, for a move in money.
 */
export function TermChange({
  value,
  children,
}: {
  /** Decides the direction; for a percent, also the text. */
  value: number | null | undefined;
  children?: React.ReactNode;
}): React.ReactElement | null {
  if (value == null || !Number.isFinite(value)) return null;
  const { dir, sign, size } = percentMove(value);
  return (
    <span className="term-chg" data-dir={dir}>
      {dir === 'flat' ? (
        <span aria-hidden="true">·</span>
      ) : (
        <MoveMark dir={dir} />
      )}
      {/* The arrow is a picture; the sign is what a screen reader and a copy hear. */}
      {sign && <span className="sr-only">{sign}</span>}
      <span>{children ?? size}</span>
    </span>
  );
}

/**
 * A price line, its high and low read off a right axis, with the dates under
 * it. Drawn in one SVG stretched to the width; the stroke keeps its weight.
 */
export function TermPriceLine({
  values,
  color,
  height,
  axis,
  dates,
}: {
  values: readonly number[];
  color: string;
  height: number;
  /** The high and the low, as printed. */
  axis: readonly [high: string, low: string];
  /** First, middle and last date labels. */
  dates?: readonly string[];
}): React.ReactElement | null {
  if (values.length < 2) return null;
  const W = 600;
  const pad = 2;
  return (
    <div className="term-plot">
      <Sparkline className="term-plot-svg" values={values} color={color} width={W} height={height} style={{ height }}>
        <line className="term-plot-grid" x1={0} x2={W} y1={pad} y2={pad} vectorEffect="non-scaling-stroke" />
        <line className="term-plot-grid" x1={0} x2={W} y1={height - pad} y2={height - pad} vectorEffect="non-scaling-stroke" />
      </Sparkline>
      <div className="term-plot-axis" style={{ height }}>
        <span>{axis[0]}</span>
        <span>{axis[1]}</span>
      </div>
      {dates && dates.length > 0 && (
        <div className="term-plot-dates">
          {dates.map((d, i) => (
            <span key={i}>{d}</span>
          ))}
        </div>
      )}
    </div>
  );
}
