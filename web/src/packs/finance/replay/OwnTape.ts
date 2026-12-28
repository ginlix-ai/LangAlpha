import type { ChartBar } from '@/lib/bars';
import { INTERVAL_SECONDS } from '@/lib/bars/chartConstants';
import { dedupeMergeByTime } from '@/lib/bars/chartDataLoaders';
import { ReplayTapeError, type ReplayTape, type ReplayTapeLoader, type ReplayTapeProblem, type ReplayTapeRequest } from './replayTape';

/** How many more times the bars of an account that has stopped are asked for while its last ones are missing. */
const LATE_TRIES = 3;

/** How far a tape's bars are wanted, and how they are kept up to date. */
export interface TapeReach {
  /** Chart seconds of the feed's last bar. */
  end: number;
  /** Seconds between reads of an account still going on, or of one that was when its replay began; absent for a finished one, read once and kept by the host. */
  pace?: number;
  /** Of an account with a `pace`: it has stopped, so its feed is read no more. */
  stopped?: boolean;
}

/**
 * The bars a replay reads for itself: of one symbol, interval, clock and start
 * for its whole life, first asked for on the chart's price basis, so a replay
 * that needs others drops it (`dispose`) and makes another. It reads the whole
 * of its window at once. `changed` is called when `bars`, `problem` or `behind`
 * is new, never after `dispose`.
 *
 * Of an account still going on, `reach` brings it to the feed's new end: the
 * bars from its last one on, joined by time, so the newest is replaced rather
 * than doubled or kept stale. One read at a time; one asked meanwhile is made
 * once it settles. An answer on another basis has the whole read again, on
 * whichever the source is on now, and a failed update leaves the bars as they
 * were, `behind`.
 */
export class OwnTape implements ReplayTape {
  /** Empty until the first read is in. */
  bars: ChartBar[] = [];
  /** The basis they came on: the one asked for, or what the windows say where none was. */
  priceTreatment: string | undefined;
  /** Why the first read failed; there are no bars then, and none will come. */
  problem: { problem: ReplayTapeProblem; window?: { from: string; to: string } } | null = null;

  /** The last update failed, so the newest bars are missing or out of date. */
  behind = false;
  /** A read is on its way. */
  reading = false;

  private readonly life = new AbortController();
  /** Asked to reach further while a read was in flight. */
  private again = false;
  private late: ReturnType<typeof setTimeout> | null = null;
  private lateTries = 0;

  constructor(
    private readonly load: ReplayTapeLoader,
    private readonly of: Pick<ReplayTapeRequest, 'symbol' | 'interval' | 'chartTz' | 'start' | 'priceTreatment'>,
    private to: TapeReach,
    private readonly changed: () => void,
  ) {
    this.read();
  }

  /** The feed was read again: bring the bars to its end. */
  reach(to: TapeReach): void {
    this.to = to;
    this.lateTries = 0;
    if (this.reading) this.again = true;
    else this.read();
  }

  dispose(): void {
    this.life.abort();
    if (this.late) clearTimeout(this.late);
    this.late = null;
  }

  private read(whole = !this.bars.length): void {
    if (this.late) clearTimeout(this.late);
    this.late = null;
    this.reading = true;
    this.again = false;
    const { signal } = this.life;
    const { of, to: { end, pace } } = this;
    // Bars read again on a basis that changed are held to none: the one first asked for is what the source has left.
    const priceTreatment = this.bars.length ? undefined : of.priceTreatment;
    const ask: ReplayTapeRequest = whole
      ? { ...of, priceTreatment, end, signal, ...(pace && { fresh: 'whole' }) }
      : { ...of, start: this.bars[this.bars.length - 1].time, priceTreatment: this.priceTreatment, end, signal, fresh: 'tail' };
    this.load(ask).then(
      (read) => {
        if (signal.aborted) return;
        if (!whole && read.priceTreatment != null && read.priceTreatment !== this.priceTreatment) {
          this.read(true);
          return;
        }
        this.bars = whole ? read.bars : dedupeMergeByTime(this.bars, read.bars).merged;
        if (whole) this.priceTreatment = read.priceTreatment;
        // One with no bars refreshed none.
        if (read.bars.length) this.behind = false;
        this.next();
        this.changed();
      },
      (error: unknown) => {
        if (signal.aborted) return;
        if (!whole && error instanceof ReplayTapeError && error.problem === 'basis') {
          this.read(true);
          return;
        }
        console.warn(`Replay bars failed to ${this.bars.length ? 'update' : 'load'}:`, error);
        // What asked for more meanwhile may have been the feed's last word: a first read is made once more for it.
        if (this.bars.length || this.again) {
          const told = this.behind;
          this.behind = this.bars.length > 0;
          this.next();
          if (this.behind !== told) this.changed();
          return;
        }
        this.reading = false;
        this.problem = error instanceof ReplayTapeError ? { problem: error.problem, window: error.window } : { problem: 'failed' };
        this.changed();
      },
    );
  }

  /**
   * After a read: the one asked for meanwhile, if any. Else, of an account
   * that has stopped while its last bars are still missing, as a source a
   * little behind leaves them, or its last update failed, ask again at the pace its feed was read, a few
   * times; what is missing then is left to the coverage note.
   */
  private next(): void {
    this.reading = false;
    if (this.again) {
      this.read();
      return;
    }
    const { end, pace, stopped } = this.to;
    if (!pace || !stopped || this.lateTries >= LATE_TRIES) return;
    if (!this.behind && this.bars[this.bars.length - 1].time + (INTERVAL_SECONDS[this.of.interval] ?? 60) > end) return;
    this.late = setTimeout(() => {
      this.lateTries++;
      this.read();
    }, pace * 1000);
  }
}
