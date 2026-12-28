import React, { useEffect, useRef, useSyncExternalStore } from 'react';
import { useTranslation } from 'react-i18next';
import { ChevronDown, Eye, LocateFixed, Pause, Play, SkipBack, SkipForward, StepBack, StepForward, X } from 'lucide-react';
import { TextShimmer } from '@/components/ui/text-shimmer';
import { useLocale } from '@/hooks/useLocale';
import { displaySpelling } from '@/lib/bars/exchanges';
import { cn } from '@/lib/utils';
import { SPEEDS, type ReplaySession } from './ReplaySession';
import { ReplayTimeline } from './ReplayTimeline';
import type { TimelineColors } from './timelinePaint';
import { formatBarTime } from './replayFormat';
import { isInOtherDialog, isKeyedControl, isOnChart, isTypingTarget, releaseClicked } from './replayKeys';
import { replayErrorText, replayStaleText } from './replayErrors';

interface Props {
  session: ReplaySession;
  colors: TimelineColors;
  /** The feed's symbols the chart can switch to, and how. */
  symbols?: readonly string[];
  onSymbol?: (symbol: string) => void;
  /** Offer "Show future"; off where the chart draws no candles to grey. */
  futureToggle?: boolean;
  /** The chart is too narrow for one row (`NARROW_CHART`). */
  narrow?: boolean;
  /** Beside an error, reads what failed again. */
  onRetry?(): void;
  /** Answer the replay's keys; off while the host is hidden, so only the replay in front takes them. */
  keys?: boolean;
  /** The chart is among a page's own content, which scrolls by the same keys: they are the replay's only on its chart (`isOnChart`). */
  embedded?: boolean;
  /** Offer Exit; off where there is nothing to leave to (`ReplayRequest.onExit`). */
  exit?: boolean;
}

/**
 * A menu drawn as one of the toolbar's buttons: the phone holds a `select` to
 * 16px type (`tokens.css`), so the choice is written by the button and the
 * select lies clear over it, a finger's height.
 */
function Pick({ label, shown, value, onPick, children }: {
  label: string;
  shown: string;
  value: string | number;
  onPick: (value: string) => void;
  children: React.ReactNode;
}): React.ReactElement {
  /** The choice is being made with a pointer, not the keyboard, which keeps its focus. */
  const pointed = useRef(false);
  return (
    <span className="chart-tool-btn replay-pick rings-within" title={label}>
      <span aria-hidden="true">{shown}</span>
      <ChevronDown size={12} aria-hidden="true" />
      <select aria-label={label} value={value} onPointerDown={() => { pointed.current = true; }} onKeyDown={() => { pointed.current = false; }}
        onChange={(e) => { onPick(e.target.value); if (pointed.current) e.currentTarget.blur(); }}>
        {children}
      </select>
    </span>
  );
}

/**
 * The replay's controls, under the chart in place of its range bar: play and
 * pause, a bar back and forward, the previous and next trade, the speed, the
 * timeline, the date at the playhead, Follow, the future toggle and Exit.
 * Space, Left / Right and, replaying an account, [ / ] work anywhere on the
 * page except in a field or a dialog over it; on a focused control (a button,
 * a checkbox, a menu) Space and the arrows are the control's, except on the
 * timeline. A held Space toggles once. The symbol picker lists the feed's
 * symbols as the chart spells them, so `700.HK` in a feed is the `0700.HK` chart.
 * On a `narrow` chart the date and the switches, the timeline and the play
 * controls take a row each, in that order, and the switches show icons alone.
 *
 * Replaying an account still going on, Live goes to its moving end and is
 * pressed while the playhead is there. The timeline's labels go to a
 * stretch, and its value names the stretch at the playhead, or that there is
 * no account there.
 */
export function ReplayTransport({ session, colors, symbols, onSymbol, onRetry, futureToggle = true, narrow = false, keys = true, embedded = false, exit = true }: Props): React.ReactElement {
  const { t } = useTranslation();
  const locale = useLocale();
  const s = useSyncExternalStore(session.subscribe, session.getState);
  const root = useRef<HTMLDivElement>(null);
  const feedMode = s.mode === 'feed';

  useEffect(() => {
    if (!keys) return;
    const onKey = (e: KeyboardEvent) => {
      if (e.defaultPrevented || e.metaKey || e.ctrlKey || e.altKey || isTypingTarget(e.target) || isInOtherDialog(e.target, root.current)) return;
      if (embedded && !isOnChart(root.current)) return;
      const space = e.key === ' ' || e.code === 'Space';
      if ((space || e.key === 'ArrowLeft' || e.key === 'ArrowRight') && isKeyedControl(e.target)) return;
      if (space) {
        if (!e.repeat) session.toggle();
      } else if (e.key === 'ArrowLeft') session.stepBy(-1);
      else if (e.key === 'ArrowRight') session.stepBy(1);
      // A plain replay has no trades, and leaves the brackets to whatever else reads them.
      else if ((e.key === '[' || e.key === ']') && session.getState().mode === 'feed') session.jumpTrade(e.key === '[' ? -1 : 1);
      else return;
      e.preventDefault();
    };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, [session, keys, embedded]);

  const ready = s.status === 'ready';
  const choices = symbols ? [...new Set(symbols.map(displaySpelling))] : [];
  const chosen = displaySpelling(s.symbol);
  const date = s.time != null ? formatBarTime(s.time, s.interval, locale) : '';
  const bands = s.timeline?.bands;
  const account = bands && s.idx >= 0 ? bands[s.stretch]?.label ?? t('marketView:replay.noAccount') : null;
  const live = ready && s.idx >= s.hi && !s.stale;
  const stale = replayStaleText(t, s, locale);
  /** Icon alone, or with a `word` beside it, which is then its name; a narrow chart leaves the word out. */
  const button = (label: string, onClick: () => void, icon: React.ReactNode, opts: { word?: string; disabled?: boolean; active?: boolean; className?: string } = {}) => (
    <button type="button" className={cn('chart-tool-btn tap-target', opts.word && 'replay-text-btn', opts.active && 'chart-tool-btn-active', opts.className)}
      title={label} aria-label={opts.word ?? label} aria-pressed={opts.active} disabled={opts.disabled} onClick={onClick}>
      {icon}{!narrow && opts.word}
    </button>
  );

  const controls = (
    <div key="controls" className="replay-controls">
      {feedMode && button(t('marketView:replay.prevTrade'), () => session.jumpTrade(-1), <SkipBack size={14} />, { disabled: !ready || !s.hasPrevTrade })}
      {button(t('marketView:replay.stepBack'), () => session.stepBy(-1), <StepBack size={14} />, { disabled: !ready || s.idx <= s.lo })}
      {button(s.playing ? t('marketView:replay.pause') : t('marketView:replay.play'), () => session.toggle(),
        s.playing ? <Pause size={14} /> : <Play size={14} />, { disabled: !ready || (!s.playing && s.hi <= s.lo), className: 'replay-play' })}
      {button(t('marketView:replay.stepForward'), () => session.stepBy(1), <StepForward size={14} />, { disabled: !ready || s.idx >= s.hi })}
      {feedMode && button(t('marketView:replay.nextTrade'), () => session.jumpTrade(1), <SkipForward size={14} />, { disabled: !ready || !s.hasNextTrade })}
      <Pick label={t('marketView:replay.speed')} shown={`${s.speed}×`} value={s.speed} onPick={(v) => session.setSpeed(Number(v))}>
        {SPEEDS.map((speed) => <option key={speed} value={speed}>{`${speed}×`}</option>)}
      </Pick>
    </div>
  );
  const strip = ready ? (
    <ReplayTimeline key="strip" lo={s.lo} hi={s.hi} idx={s.idx} marks={s.timeline} colors={colors}
      onSeek={(bar) => session.seek(bar)} label={t('marketView:replay.timeline')} valueText={account ? `${date}, ${account}` : date} here={s.stretch}
      onBand={(band) => { session.pause(); session.seek(band.lo); }} />
  ) : (
    <div key="strip" className="replay-status">
      {s.status === 'error'
        ? (
          <>
            <span className="replay-down">{replayErrorText(t, s)}</span>
            {onRetry && <button type="button" className="chart-tool-btn replay-text-btn tap-target" onClick={onRetry}>{t('common.retry')}</button>}
          </>
        )
        : <TextShimmer as="span" duration={1.5}>{t('marketView:replay.loading')}</TextShimmer>}
    </div>
  );
  const right = (
    <div key="right" className="replay-right">
      {feedMode && s.feed?.open && (
        <button type="button" className={cn('chart-tool-btn tap-target replay-text-btn replay-live', live && 'replay-live-here')}
          title={stale ?? (live ? t('marketView:replay.liveHere') : t('marketView:replay.liveHint'))} aria-pressed={live} disabled={!ready}
          onClick={() => { session.pause(); session.seek(s.hi); }}>
          <span className="replay-live-dot" aria-hidden="true" />{t('marketView:replay.live')}
        </button>
      )}
      <span className="replay-date">{date}</span>
      {feedMode && choices.some((sym) => sym !== chosen) && onSymbol && (
        <Pick label={t('marketView:replay.symbol')} shown={choices.includes(chosen) ? chosen : s.symbol} value={choices.includes(chosen) ? chosen : ''}
          onPick={(v) => { if (v) onSymbol(v); }}>
          {!choices.includes(chosen) && <option value="">{s.symbol}</option>}
          {choices.map((sym) => <option key={sym} value={sym}>{sym}</option>)}
        </Pick>
      )}
      {button(t('marketView:replay.followHint'), () => session.setFollow(!s.follow), <LocateFixed size={13} />, { word: t('marketView:replay.follow'), active: s.follow })}
      {futureToggle && button(t('marketView:replay.showFutureHint'), () => session.setShowFuture(!s.showFuture), <Eye size={13} />,
        { word: t('marketView:replay.showFuture'), active: s.showFuture })}
      {exit && button(t('marketView:replay.exit'), () => session.exit(), <X size={13} />, { word: t('marketView:replay.exitShort') })}
    </div>
  );

  return (
    <div ref={root} className={cn('replay-transport rule-t', narrow && 'replay-transport-narrow')} role="toolbar" aria-label={t('marketView:replay.transport')}
      data-html2canvas-ignore="true" onClick={releaseClicked}>
      {narrow ? [right, strip, controls] : [controls, strip, right]}
    </div>
  );
}
