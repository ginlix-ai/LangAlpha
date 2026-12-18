import { foldMinuteBar } from './formingBar';
import type { ChartBar } from './marketProtocol';

export function sameBar(a: ChartBar | undefined, b: ChartBar) {
  return a?.time === b.time && a.open === b.open && a.high === b.high &&
    a.low === b.low && a.close === b.close && a.volume === b.volume;
}

/** The bars endpoint has a bucket cursor, not a last-included trade id.
 * A changed REST head supersedes ticks up to request start. Replay ticks
 * observed during the request. A repeated cached head supersedes nothing. */
export class IntradayUpdates {
  private served?: ChartBar;
  private pending?: ChartBar[];
  private latest: number;
  private readonly seconds: number;

  constructor(seconds: number, lastTick = 0) {
    this.latest = lastTick;
    this.seconds = seconds;
  }

  begin() { this.pending = []; }
  end() { this.pending = undefined; }

  accept(bars: ChartBar[], tick: ChartBar) {
    if (!(tick.close > 0) || !(tick.time > this.latest)) return bars;
    this.latest = tick.time;
    this.pending?.push(tick);
    return foldMinuteBar(bars, tick, this.seconds);
  }

  seed(bars: ChartBar[]) {
    this.served = bars.at(-1);
    let result = bars;
    for (const tick of this.pending ?? []) result = foldMinuteBar(result, tick, this.seconds);
    this.end();
    return result;
  }

  corrections(current: ChartBar[], incoming: ChartBar[], cached = false) {
    const head = incoming.at(-1);
    if (!head || !current.length) return [];
    // A protocol poll can read an older cache entry than the initial
    // history route. A cache hit alone is normal for REST-only symbols.
    const older = this.served && head.time < this.served.time;
    const live = current.at(-1)!.time === head.time && this.latest >= head.time;
    const keepHead = older || sameBar(this.served, head) || (cached && live);
    if (!keepHead) this.served = head;
    // Both arrays are ordered. Walk just the overlapping tail, including
    // buckets that closed or were skipped while the socket advanced.
    const changes: ChartBar[] = [];
    let i = current.length - 1;
    for (let j = incoming.length - 1; j >= 0; j--) {
      let bar = incoming[j];
      if (bar.time < current[0].time) break;
      if (bar === head && keepHead) continue;
      while (i >= 0 && current[i].time > bar.time) i--;
      if (bar === head) {
        for (const tick of this.pending ?? []) {
          if (tick.time >= bar.time && tick.time < bar.time + this.seconds) {
            bar = foldMinuteBar([bar], tick, this.seconds)[0];
          }
        }
      }
      if (!sameBar(current[i], bar)) changes.push(bar);
    }
    return changes.reverse();
  }
}
