import React, { useEffect, useMemo, useRef } from 'react';
import { useTranslation } from 'react-i18next';
import { cn } from '@/lib/utils';
import type { TimelineBand, TimelineMarks } from './replayModel';
import { paintPlayhead, paintStrip, STRIP_PAD, type TimelineColors } from './timelinePaint';
import { timelineScale } from './timelineScale';

interface Props {
  lo: number;
  hi: number;
  idx: number;
  marks: TimelineMarks | null;
  colors: TimelineColors;
  /** Go to a bar, `lo` to `hi`. */
  onSeek: (bar: number) => void;
  label: string;
  valueText: string;
  /** A stretch's label was pressed. */
  onBand?: (band: TimelineBand) => void;
  /** The band the playhead is in (`ReplayState.stretch`); -1 for none. */
  here?: number;
}

/**
 * The replay's window as a strip (`paintStrip`): each account's stretch and
 * drawdown, a mark per fill, and the playhead, what is past it faint. It
 * covers the whole window, to pick a moment from. Drag or click to
 * seek. The arrow keys step as they do anywhere in the replay, focused here
 * too, where they would be left to any other control; Home and End go to the
 * window's first and last bar.
 *
 * A feed of several accounts draws a band per stretch, a gap where there is
 * none, each wide enough to pick a day from (`timelineScale`), and labels them
 * above the strip: a label is a button to the start of its stretch and stands
 * over it. One that starts in the last fifth hangs from its band's end
 * instead, so a short last stretch keeps its label on the strip. A label too
 * long for the room before the next is cut short, whole in its tooltip.
 */
export function ReplayTimeline({ lo, hi, idx, marks, colors, onSeek, label, valueText, onBand, here = -1 }: Props): React.ReactElement {
  const { t } = useTranslation();
  const canvasRef = useRef<HTMLCanvasElement>(null);
  const seekFrame = useRef(0);
  const pending = useRef<number | null>(null);
  const bands = marks?.bands;
  const labelled = !!bands?.length;
  const scale = useMemo(() => timelineScale(lo, hi, bands), [lo, hi, bands]);

  // The track, drawdown and ticks change only with the feed, the window or the size; the playhead every step.
  const backdrop = useRef<{ key: unknown[]; canvas: HTMLCanvasElement } | null>(null);
  // What the size observer repaints with: the latest props' painter.
  const paintRef = useRef<() => void>(() => {});
  useEffect(() => {
    const canvas = canvasRef.current;
    if (!canvas) return;
    const paint = () => {
      const ctx = canvas.getContext('2d');
      if (!ctx) return;
      const dpr = window.devicePixelRatio || 1;
      const w = canvas.clientWidth;
      const h = canvas.clientHeight;
      if (!w || !h) return;
      if (canvas.width !== Math.round(w * dpr) || canvas.height !== Math.round(h * dpr)) {
        canvas.width = Math.round(w * dpr);
        canvas.height = Math.round(h * dpr);
      }
      const key = [marks, lo, hi, w, h, dpr, colors];
      if (!backdrop.current || backdrop.current.key.some((v, i) => v !== key[i])) {
        const back = document.createElement('canvas');
        back.width = canvas.width;
        back.height = canvas.height;
        const b = back.getContext('2d');
        b?.setTransform(dpr, 0, 0, dpr, 0, 0);
        if (b) paintStrip(b, { w, scale, lo, hi, marks, colors });
        backdrop.current = { key, canvas: back };
      }
      paintPlayhead(ctx, backdrop.current.canvas, { w, dpr, scale, idx, colors });
    };
    paintRef.current = paint;
    paint();
  }, [lo, hi, idx, marks, colors, scale]);
  // One observer for the canvas's life, not one per frame; under labels it is another canvas.
  useEffect(() => {
    const canvas = canvasRef.current;
    if (!canvas) return;
    const ro = new ResizeObserver(() => paintRef.current());
    ro.observe(canvas);
    return () => ro.disconnect();
  }, [labelled]);

  useEffect(() => () => cancelAnimationFrame(seekFrame.current), []);

  // One seek per frame however fast the pointer moves: a seek past a few bars redraws the series.
  const seekAt = (clientX: number) => {
    const canvas = canvasRef.current;
    if (!canvas) return;
    const rect = canvas.getBoundingClientRect();
    pending.current = rect.width ? Math.round(scale.barAt((clientX - rect.left - STRIP_PAD) / (rect.width - 2 * STRIP_PAD))) : lo;
    if (seekFrame.current) return;
    seekFrame.current = requestAnimationFrame(() => {
      seekFrame.current = 0;
      if (pending.current != null) onSeek(pending.current);
      pending.current = null;
    });
  };

  const canvas = (
    <canvas
      ref={canvasRef}
      className="replay-timeline"
      role="slider"
      tabIndex={0}
      aria-label={label}
      aria-valuemin={lo}
      aria-valuemax={hi}
      aria-valuenow={Math.max(lo, idx)}
      aria-valuetext={valueText}
      title={t('marketView:replay.timelineHint')}
      data-replay-timeline=""
      onKeyDown={(e) => {
        if (e.key !== 'Home' && e.key !== 'End') return;
        e.preventDefault();
        onSeek(e.key === 'Home' ? lo : hi);
      }}
      onPointerDown={(e) => {
        e.currentTarget.setPointerCapture(e.pointerId);
        seekAt(e.clientX);
      }}
      onPointerMove={(e) => {
        if (e.currentTarget.hasPointerCapture(e.pointerId)) seekAt(e.clientX);
      }}
    />
  );
  if (!bands?.length) return canvas;
  const hangs = (k: number) => scale.bands[k].from > 0.8;
  /** Where label `k`'s room ends and the next one's begins: the next stretch, or, where that label hangs back over it, halfway. */
  const edge = (k: number) => {
    if (k < 0) return 0;
    if (k + 1 >= bands.length) return 1;
    if (!hangs(k + 1)) return scale.bands[k + 1].from;
    return hangs(k) ? scale.bands[k].to : (scale.bands[k].from + scale.bands[k + 1].to) / 2;
  };
  return (
    <div className="replay-strip">
      <div className="replay-bands">
        {bands.map((band, k) => {
          const { from, to } = scale.bands[k];
          const right = hangs(k);
          const room = right ? to - edge(k - 1) : edge(k) - from;
          return (
            <button key={k} type="button" className={cn('replay-band tap-target', band.muted && 'replay-band-muted', here === k && 'replay-band-here')}
              style={{ ...(right ? { right: `${(1 - to) * 100}%` } : { left: `${from * 100}%` }), maxWidth: `${room * 100}%` }}
              title={t('marketView:replay.goToStretch', { label: band.label })} aria-label={t('marketView:replay.goToStretch', { label: band.label })}
              onClick={() => onBand?.(band)}>
              <span className="block truncate">{band.label}</span>
            </button>
          );
        })}
      </div>
      {canvas}
    </div>
  );
}
