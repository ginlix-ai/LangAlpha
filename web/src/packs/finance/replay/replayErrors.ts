import type { TFunction } from 'i18next';
import type { ReplayState } from './ReplaySession';
import type { ReplayTapeProblem } from './replayTape';
import { formatBarTime } from './replayFormat';

const TAPE_PROBLEM: Record<ReplayTapeProblem, string> = {
  failed: 'marketView:replay.tapeError.failed',
  truncated: 'marketView:replay.tapeError.truncated',
  basis: 'marketView:replay.tapeError.basis',
  empty: 'marketView:replay.tapeError.empty',
};

/**
 * Why a replay failed, in the reader's words: the feed's own message where it
 * gave one worth showing, else a line per what went wrong with the feed or
 * its bars, with the dates it concerns.
 */
export function replayErrorText(t: TFunction, { error, feedError, tapeError }: Pick<ReplayState, 'error' | 'feedError' | 'tapeError'>): string {
  if (error === 'feed') return feedError ?? t('marketView:replay.errorFeed');
  const text = t(TAPE_PROBLEM[tapeError?.problem ?? 'failed']);
  const window = tapeError?.window;
  return window ? t('marketView:replay.tapeErrorWindow', { text, from: window.from, to: window.to }) : text;
}

/** That an account still going on is shown as of its last good read (`ReplayState.stale`), and what is missing; null when it is up to date. */
export function replayStaleText(t: TFunction, { stale, openAsOf }: Pick<ReplayState, 'stale' | 'openAsOf'>, locale: string): string | null {
  if (stale === 'prices') return t('marketView:replay.stalePrices');
  return stale && openAsOf != null ? t('marketView:replay.stale', { time: formatBarTime(openAsOf, '1min', locale) }) : null;
}
