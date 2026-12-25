import type { TFunction } from 'i18next';
import type { ReplayState } from './ReplaySession';
import type { ReplayTapeProblem } from './replayTape';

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
