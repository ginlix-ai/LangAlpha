import React, { useEffect, useRef, useSyncExternalStore } from 'react';
import { useTranslation } from 'react-i18next';
import { LocateFixed, Pause, Play, StepBack, StepForward, X } from 'lucide-react';
import { TextShimmer } from '@/components/ui/text-shimmer';
import { useLocale } from '@/hooks/useLocale';
import { cn } from '@/lib/utils';
import { SPEEDS, type ReplaySession } from './ReplaySession';
import { ReplayTimeline, type TimelineColors } from './ReplayTimeline';
import { formatBarTime } from './replayFormat';
import { isInOtherDialog, isKeyedControl, isTypingTarget, releaseClicked } from './replayKeys';

interface Props {
  session: ReplaySession;
  colors: TimelineColors;
  /** Offer "Show future"; off where the chart draws no candles to grey. */
  futureToggle?: boolean;
  /** Answer the replay's keys; off while the host is hidden, so only the replay in front takes them. */
  keys?: boolean;
}

/**
 * The replay's controls, under the chart in place of its range bar: play and
 * pause, a bar back and forward, the speed, the timeline, the date at the
 * playhead, Follow, the future toggle and Exit. Space and Left / Right work
 * anywhere on the page except in a field or a dialog over it; on a focused control (a button, a
 * checkbox, a menu) Space and the arrows are the control's, except on the
 * timeline. A held Space toggles once.
 */
export function ReplayTransport({ session, colors, futureToggle = true, keys = true }: Props): React.ReactElement {
  const { t } = useTranslation();
  const locale = useLocale();
  const s = useSyncExternalStore(session.subscribe, session.getState);
  const root = useRef<HTMLDivElement>(null);
  /** The speed is being picked with a pointer, not the keyboard, which keeps its focus. */
  const pointed = useRef(false);

  useEffect(() => {
    if (!keys) return;
    const onKey = (e: KeyboardEvent) => {
      if (e.defaultPrevented || e.metaKey || e.ctrlKey || e.altKey || isTypingTarget(e.target) || isInOtherDialog(e.target, root.current)) return;
      const space = e.key === ' ' || e.code === 'Space';
      if ((space || e.key === 'ArrowLeft' || e.key === 'ArrowRight') && isKeyedControl(e.target)) return;
      if (space) {
        if (!e.repeat) session.toggle();
      } else if (e.key === 'ArrowLeft') session.stepBy(-1);
      else if (e.key === 'ArrowRight') session.stepBy(1);
      else return;
      e.preventDefault();
    };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, [session, keys]);

  const ready = s.status === 'ready';
  const date = s.time != null ? formatBarTime(s.time, s.interval, locale) : '';
  const button = (label: string, onClick: () => void, icon: React.ReactNode, opts: { disabled?: boolean; active?: boolean; className?: string } = {}) => (
    <button type="button" className={cn('chart-tool-btn tap-target', opts.active && 'chart-tool-btn-active', opts.className)}
      title={label} aria-label={label} aria-pressed={opts.active} disabled={opts.disabled} onClick={onClick}>
      {icon}
    </button>
  );

  return (
    <div ref={root} className="replay-transport rule-t" role="toolbar" aria-label={t('marketView:replay.transport')} data-html2canvas-ignore="true"
      onClick={releaseClicked}>
      <div className="replay-controls">
        {button(t('marketView:replay.stepBack'), () => session.stepBy(-1), <StepBack size={14} />, { disabled: !ready || s.idx <= s.lo })}
        {button(s.playing ? t('marketView:replay.pause') : t('marketView:replay.play'), () => session.toggle(),
          s.playing ? <Pause size={14} /> : <Play size={14} />, { disabled: !ready || (!s.playing && s.hi <= s.lo), className: 'replay-play' })}
        {button(t('marketView:replay.stepForward'), () => session.stepBy(1), <StepForward size={14} />, { disabled: !ready || s.idx >= s.hi })}
        <select className="replay-select" aria-label={t('marketView:replay.speed')} title={t('marketView:replay.speed')}
          value={s.speed} onPointerDown={() => { pointed.current = true; }} onKeyDown={() => { pointed.current = false; }}
          onChange={(e) => { session.setSpeed(Number(e.target.value)); if (pointed.current) e.currentTarget.blur(); }}>
          {SPEEDS.map((speed) => <option key={speed} value={speed}>{`${speed}×`}</option>)}
        </select>
      </div>
      {ready ? (
        <ReplayTimeline lo={s.lo} hi={s.hi} idx={s.idx} colors={colors}
          onSeek={(f) => session.seekFraction(f)} label={t('marketView:replay.timeline')} valueText={date} />
      ) : (
        <div className="replay-status">
          <TextShimmer as="span" duration={1.5}>{t('marketView:replay.loading')}</TextShimmer>
        </div>
      )}
      <div className="replay-right">
        <span className="replay-date">{date}</span>
        <button type="button" className={cn('chart-tool-btn replay-text-btn tap-target', s.follow && 'chart-tool-btn-active')}
          aria-pressed={s.follow} title={t('marketView:replay.followHint')} onClick={() => session.setFollow(!s.follow)}>
          <LocateFixed size={13} />{t('marketView:replay.follow')}
        </button>
        {futureToggle && (
          <label className="replay-toggle tap-target" title={t('marketView:replay.showFutureHint')}>
            <input type="checkbox" checked={s.showFuture} onChange={(e) => session.setShowFuture(e.target.checked)} />
            {t('marketView:replay.showFuture')}
          </label>
        )}
        <button type="button" className="chart-tool-btn replay-text-btn tap-target" onClick={() => session.exit()} title={t('marketView:replay.exit')}>
          <X size={13} />{t('marketView:replay.exitShort')}
        </button>
      </div>
    </div>
  );
}
