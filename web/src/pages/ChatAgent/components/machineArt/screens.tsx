/**
 * What a machine's screen shows: dark while off, its setup typing in while it
 * gets ready, and while it runs the app, in the reader's theme, under the
 * chrome of the system it runs: a Mac's menu bar, Windows' taskbar, or the
 * tiled terminal of a Linux desk.
 *
 * Drawn on a canvas 160 units wide whatever the screen, so the same app sits
 * in each.
 */
import { useEffect, useState, type CSSProperties, type ReactNode } from 'react';

import { DURATION } from '@/lib/motion';

import type { MachineState } from './machine';
import { rp, useClipId } from './parts';

const W = 160;

export type System = 'mac' | 'windows' | 'linux';

const PRICE: [number, number][] = [
  [0, 0.78], [0.09, 0.66], [0.18, 0.71], [0.28, 0.5], [0.38, 0.57], [0.48, 0.42], [0.58, 0.47], [0.69, 0.26], [0.8, 0.33], [0.9, 0.14], [1, 0.08],
];
const VOLUME = [0.4, 0.62, 0.35, 0.8, 0.5, 0.44, 0.7, 1, 0.58, 0.76, 0.52, 0.9];

/** A price over its volume. */
function Chart({ x, y, w, h }: { x: number; y: number; w: number; h: number }) {
  const bar = w / VOLUME.length;
  return (
    <>
      {[0.12, 0.38, 0.64].map((at) => (
        <path key={at} className="ma-app-rule" d={`M${x} ${y + h * at}h${w}`} />
      ))}
      <polyline className="ma-app-line" points={PRICE.map(([px, py]) => `${x + w * px},${y + h * 0.72 * py}`).join(' ')} />
      {VOLUME.map((v, i) => (
        <rect key={i} className="ma-app-bar" x={x + i * bar + bar * 0.18} y={y + h - h * 0.2 * v} width={bar * 0.64} height={h * 0.2 * v} />
      ))}
    </>
  );
}

function Lines({ x, y, widths, gap = 4.2, h = 1.5 }: { x: number; y: number; widths: number[]; gap?: number; h?: number }) {
  return (
    <>
      {widths.map((w, i) => (
        <rect key={i} className="ma-app-text" x={x} y={y + i * gap} width={w} height={h} rx={h / 2} />
      ))}
    </>
  );
}

/** The app, in miniature: its rail, a chat with its composer, and the chart the answer made. */
function App({ h }: { h: number }) {
  const chat = { x: 34, w: 60 };
  const panel = 100;
  return (
    <>
      <rect width={W} height={h} className="ma-app-page" />
      <rect width={28} height={h} className="ma-app-side" />
      <rect x={4.5} y={5} width={4} height={4} rx={1.2} className="ma-app-accent" />
      <rect x={10.5} y={6.1} width={11} height={1.8} rx={0.9} className="ma-app-ink" />
      <rect x={2.5} y={14} width={23} height={6} rx={1.6} className="ma-app-tile" />
      <Lines x={5} y={16.2} widths={[14, 11, 16, 9, 13]} gap={6.4} />

      <rect x={chat.x + chat.w - 27} y={6} width={27} height={7.5} rx={2.6} className="ma-app-tile" />
      <rect x={chat.x + chat.w - 23} y={9} width={19} height={1.5} rx={0.75} className="ma-app-text" />
      <rect x={chat.x} y={19} width={24} height={2} rx={1} className="ma-app-ink" />
      <Lines x={chat.x} y={24.5} widths={[58, 53, 56, 31]} />
      <Lines x={chat.x} y={44.5} widths={[55, 58, 40]} />
      <rect x={chat.x} y={h - 15} width={chat.w} height={11} rx={3} className="ma-app-card" />
      <rect x={chat.x + 4} y={h - 10.4} width={20} height={1.6} rx={0.8} className="ma-app-text" />
      <circle cx={chat.x + chat.w - 5.4} cy={h - 9.5} r={2.6} className="ma-app-ink" />

      <path className="ma-app-rule" d={`M${panel} 0V${h}`} />
      <rect x={panel + 6} y={6} width={17} height={2} rx={1} className="ma-app-ink" />
      <rect x={panel + 6} y={10.4} width={27} height={1.5} rx={0.75} className="ma-app-text" />
      <Chart x={panel + 6} y={17} w={W - panel - 12} h={h * 0.44} />
      {[0, 1, 2].map((i) => (
        <g key={i} transform={`translate(${panel + 6} ${17 + h * 0.44 + 7 + i * 6})`}>
          <rect width={15} height={1.5} rx={0.75} className="ma-app-text" />
          <rect x={W - panel - 12 - 9} width={9} height={1.5} rx={0.75} className="ma-app-ink" />
        </g>
      ))}
    </>
  );
}

const MENU_H = 4.6;

/** A Mac: the menu bar, tall enough to pass a notch where the screen has one. */
function MacScreen({ h }: { h: number }) {
  return (
    <>
      <g transform={`translate(0 ${MENU_H})`}>
        <App h={h - MENU_H} />
      </g>
      <rect width={W} height={MENU_H} className="ma-app-page" />
      <rect width={W} height={MENU_H} className="ma-app-side" />
      <circle cx={4.6} cy={MENU_H / 2} r={0.95} className="ma-app-ink" />
      {[8, 16, 22, 28.5].map((x, i) => (
        <rect key={x} x={x} y={MENU_H / 2 - 0.55} width={[6, 4, 4.5, 4][i]} height={1.1} rx={0.55} className={i ? 'ma-app-text' : 'ma-app-ink'} />
      ))}
      {[133, 138, 143].map((x) => (
        <rect key={x} x={x} y={MENU_H / 2 - 0.8} width={2.4} height={1.6} rx={0.5} className="ma-app-text" />
      ))}
      <rect x={148.5} y={MENU_H / 2 - 0.55} width={8} height={1.1} rx={0.55} className="ma-app-text" />
    </>
  );
}

const TASK_H = 8;
const TITLE_H = 5;

/** Windows: the app's title bar with its three buttons, and the taskbar, its icons in the middle. */
function WindowsScreen({ h }: { h: number }) {
  const y = h - TASK_H;
  const icon = 4.2;
  const pitch = 7;
  const x0 = W / 2 - (5 * pitch - (pitch - icon)) / 2;
  const pane = icon / 2 - 0.22;
  return (
    <>
      <g transform={`translate(0 ${TITLE_H})`}>
        <App h={y - TITLE_H} />
      </g>
      <rect width={W} height={TITLE_H} className="ma-app-page" />
      <rect width={W} height={TITLE_H} className="ma-app-side" />
      <rect x={4.5} y={1.95} width={12} height={1.1} rx={0.55} className="ma-app-text" />
      <path className="ma-app-glyph" d={`M138 2.5h2.6M145.4 1.3h2.4v2.4h-2.4ZM152.7 1.3l2.4 2.4M155.1 1.3l-2.4 2.4`} />
      <rect y={y} width={W} height={TASK_H} className="ma-app-page" />
      <rect y={y} width={W} height={TASK_H} className="ma-app-tile" />
      <g transform={`translate(${x0} ${y + (TASK_H - icon) / 2})`}>
        {[0, 1, 2, 3].map((i) => (
          <rect key={i} x={(i % 2) * (pane + 0.44)} y={Math.floor(i / 2) * (pane + 0.44)} width={pane} height={pane} className="ma-app-ink" />
        ))}
        {[1, 2, 3, 4].map((i) => (
          <rect key={i} x={i * pitch} width={icon} height={icon} rx={1} className={i === 4 ? 'ma-app-accent' : 'ma-app-icon'} />
        ))}
        <rect x={4 * pitch + 1} y={icon + 0.9} width={icon - 2} height={0.7} rx={0.35} className="ma-app-ink" />
      </g>
      <rect x={147} y={y + 2.3} width={8.5} height={1.1} rx={0.55} className="ma-app-text" />
      <rect x={149.5} y={y + 4.6} width={6} height={1.1} rx={0.55} className="ma-app-text" />
    </>
  );
}

/** Linux: a tiled desk, the terminal beside a load monitor and the chart. Dark in either theme, as a terminal is. */
function LinuxScreen({ h }: { h: number }) {
  const bar = 5.6;
  const gap = 2.4;
  const split = 98;
  const top = bar + gap;
  const right = { x: split + gap, w: W - split - 2 * gap };
  const half = (h - top - 2 * gap) / 2;
  const load = [0.72, 0.46, 0.88, 0.3];
  const fs = 6.2;
  const line = (i: number, body: ReactNode) => (
    <text key={i} x={gap + 5} y={top + 10.5 + i * fs * 1.55} fontSize={fs}>{body}</text>
  );
  const prompt = <tspan className="ma-term-prompt">dev@lab</tspan>;
  return (
    <>
      <rect width={W} height={h} className="ma-tile-ground" />
      {[0, 1, 2, 3].map((i) => (
        <rect key={i} x={gap + i * 4.6} y={1.6} width={3} height={2.6} rx={0.7} className={i ? 'ma-tile-off' : 'ma-tile-on'} />
      ))}
      <rect x={W - gap - 13} y={2.2} width={13} height={1.4} rx={0.7} className="ma-tile-off" />
      <rect x={gap} y={top} width={split - gap} height={h - top - gap} rx={1.6} className="ma-tile is-focus" />
      <g className="ma-term">
        {line(0, <>{prompt}:~$ langalpha</>)}
        {line(1, 'connected')}
        {line(2, 'runtime ready')}
        {line(4, <>{prompt}:~$ ▍</>)}
      </g>
      <rect x={right.x} y={top} width={right.w} height={half} rx={1.6} className="ma-tile" />
      {load.map((v, i) => {
        const y = top + 5.2 + i * ((half - 7) / load.length);
        const w = right.w - 10;
        return (
          <g key={i}>
            <rect x={right.x + 5} y={y} width={w} height={2.6} rx={0.6} className="ma-tile-off is-faint" />
            <rect x={right.x + 5} y={y} width={w * v} height={2.6} rx={0.6} className="ma-tile-off" />
          </g>
        );
      })}
      <rect x={right.x} y={top + half + gap} width={right.w} height={half - gap / 2} rx={1.6} className="ma-tile" />
      <polyline
        className="ma-app-line"
        points={PRICE.map(([px, py]) => `${right.x + 5 + (right.w - 10) * px},${top + half + gap + 5 + (half - 12) * py}`).join(' ')}
      />
    </>
  );
}

/** A machine getting ready: its setup typing in at a corner of the dark screen,
 *  a line a beat, then a waiting cursor. Small and faint, to be glanced at
 *  rather than read; the picture takes its place once the machine runs. */
function SetupLog({ h }: { h: number }) {
  const fs = h / 17;
  const x = W * 0.07;
  const line = (i: number) => ({ x, y: h * 0.17 + i * fs * 1.55, fontSize: fs, style: { '--ma-line': i } as CSSProperties });
  // Each step, and the word it ends on once done, in a column of its own.
  const steps: [string, string][] = [['folder', 'ok'], ['runtime', 'ok'], ['connect', '']];
  return (
    <g className="ma-term ma-setup">
      <text {...line(0)} className="ma-setup-line">
        <tspan className="ma-term-prompt">$</tspan> langalpha setup
      </text>
      {steps.map(([step, done], i) => (
        <text key={step} {...line(i + 1)} className="ma-setup-line">
          {step}
          {done && <tspan x={x + fs * 5.4}>{done}</tspan>}
        </text>
      ))}
      <text {...line(steps.length + 1)} className="ma-setup-line ma-setup-cursor">▍</text>
    </g>
  );
}

/**
 * True while `on`, and for `ms` after, so what leaves can fade out where it
 * stood rather than vanish under what fades in.
 */
function useLinger(on: boolean, ms: number): boolean {
  const [shown, setShown] = useState(on);
  if (on && !shown) setShown(true);
  useEffect(() => {
    if (on || !shown) return;
    const timer = setTimeout(() => setShown(false), ms);
    return () => clearTimeout(timer);
  }, [on, shown, ms]);
  return on || shown;
}

const PICTURE = { mac: MacScreen, windows: WindowsScreen, linux: LinuxScreen } satisfies Record<System, unknown>;

interface ScreenProps {
  x: number;
  y: number;
  w: number;
  h: number;
  /** Corner radii, top and bottom. */
  rt?: number;
  rb?: number;
  state: MachineState;
  system: System;
}

/** A screen: dark glass, the setup log while the machine gets ready, the
 *  picture fading in while it runs, a faint glare. The log fades out as the
 *  picture fades in: cut at once, a start quicker than the log showed an empty
 *  screen between the two. */
export function Screen({ x, y, w, h, rt = 0, rb = 0, state, system }: ScreenProps) {
  const id = useClipId();
  const setup = useLinger(state === 'prep', DURATION.fold * 1000);
  const Picture = PICTURE[system];
  const scale = w / W;
  const ch = h / scale;
  return (
    <>
      <clipPath id={id}>
        <path d={rp(x, y, w, h, rt, rb)} />
      </clipPath>
      <g clipPath={`url(#${id})`}>
        <g transform={`translate(${x} ${y}) scale(${scale})`}>
          <rect width={W} height={ch} className="ma-glass" />
          {setup && (
            <g className="ma-screen" style={{ opacity: state === 'prep' ? 1 : 0 }}>
              <SetupLog h={ch} />
            </g>
          )}
          <g className="ma-screen" style={{ opacity: state === 'on' ? 1 : 0 }}>
            <Picture h={ch} />
          </g>
          <path className="ma-glare" d={`M${W * 0.56} 0H${W * 0.84}L${W * 0.52} ${ch}H${W * 0.24}Z`} />
        </g>
      </g>
    </>
  );
}
