import React, { useEffect, useRef } from 'react';
import { useTranslation } from 'react-i18next';

export interface TimelineColors {
  track: string;
  played: string;
  playhead: string;
}

interface Props {
  lo: number;
  hi: number;
  idx: number;
  colors: TimelineColors;
  /** A share of the way from `lo` to `hi`. */
  onSeek: (fraction: number) => void;
  label: string;
  valueText: string;
}

const TRACK_TOP = 10;
const TRACK_H = 14;

function paintBackdrop(ctx: CanvasRenderingContext2D, { w, dpr, colors }: { w: number; dpr: number; colors: TimelineColors }): void {
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  ctx.fillStyle = colors.track;
  ctx.fillRect(0, TRACK_TOP, w, TRACK_H);
}

/**
 * The replay's window as a strip: the part played lit, and the playhead.
 * Drag or click to seek. The arrow keys step as they do anywhere in the
 * replay, focused here too, where they would be left to any other control;
 * Home and End go to the window's first and last bar.
 */
export function ReplayTimeline({ lo, hi, idx, colors, onSeek, label, valueText }: Props): React.ReactElement {
  const { t } = useTranslation();
  const canvasRef = useRef<HTMLCanvasElement>(null);
  const seekFrame = useRef(0);
  const pending = useRef<number | null>(null);

  // The track changes only with the size or the colors; the playhead every step.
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
      const span = Math.max(1, hi - lo);
      const x = (i: number) => ((i - lo) / span) * w;
      const key = [w, h, dpr, colors];
      if (!backdrop.current || backdrop.current.key.some((v, i) => v !== key[i])) {
        const back = document.createElement('canvas');
        back.width = canvas.width;
        back.height = canvas.height;
        const b = back.getContext('2d');
        if (b) paintBackdrop(b, { w, dpr, colors });
        backdrop.current = { key, canvas: back };
      }
      ctx.setTransform(1, 0, 0, 1, 0, 0);
      ctx.clearRect(0, 0, canvas.width, canvas.height);
      ctx.drawImage(backdrop.current.canvas, 0, 0);
      ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
      ctx.fillStyle = colors.played;
      ctx.fillRect(0, TRACK_TOP, Math.max(0, x(idx)), TRACK_H);
      const px = x(idx);
      ctx.fillStyle = colors.playhead;
      ctx.fillRect(px - 1, TRACK_TOP - 4, 2, TRACK_H + 8);
      ctx.beginPath();
      ctx.arc(px, TRACK_TOP + TRACK_H / 2, 5, 0, Math.PI * 2);
      ctx.fill();
    };
    paintRef.current = paint;
    paint();
  }, [lo, hi, idx, colors]);
  // One observer for the canvas's life, not one per frame.
  useEffect(() => {
    const canvas = canvasRef.current;
    if (!canvas) return;
    const ro = new ResizeObserver(() => paintRef.current());
    ro.observe(canvas);
    return () => ro.disconnect();
  }, []);

  useEffect(() => () => cancelAnimationFrame(seekFrame.current), []);

  // One seek per frame however fast the pointer moves: a seek past a few bars redraws the series.
  const seekAt = (clientX: number) => {
    const canvas = canvasRef.current;
    if (!canvas) return;
    const rect = canvas.getBoundingClientRect();
    pending.current = rect.width ? (clientX - rect.left) / rect.width : 0;
    if (seekFrame.current) return;
    seekFrame.current = requestAnimationFrame(() => {
      seekFrame.current = 0;
      if (pending.current != null) onSeek(pending.current);
      pending.current = null;
    });
  };

  return (
    <canvas
      ref={canvasRef}
      className="replay-timeline"
      role="slider"
      tabIndex={0}
      aria-label={label}
      aria-valuemin={lo}
      aria-valuemax={hi}
      aria-valuenow={idx}
      aria-valuetext={valueText}
      title={t('marketView:replay.timelineHint')}
      data-replay-timeline=""
      onKeyDown={(e) => {
        if (e.key !== 'Home' && e.key !== 'End') return;
        e.preventDefault();
        onSeek(e.key === 'Home' ? 0 : 1);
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
}
