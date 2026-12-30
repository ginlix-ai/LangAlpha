/**
 * Live-zone timing: the exposure window, the fold a leaving row gives back
 * and the status line's hold. Its one import is lib/motion, itself a leaf,
 * and it has to stay that way: the e2e live-zone spec reads it from Node,
 * where the rest of the render-block module graph (i18n JSON) cannot load.
 * The path is relative for the same reason, since Node does not know the `@`
 * alias.
 */
import { DURATION, EASE_COLLAPSE } from '../../../../lib/motion';

/** Minimum time a just-completed item stays in the live zone before folding. */
export const MIN_LIVE_EXPOSURE_MS = 1800;

/** The height a leaving row gives back. It is a fold, not the exit: the row
 *  has faded out before its box is gone. The count that takes the place of the
 *  rows it counts opens on it too, so the two trade height in step. A tween, which
 *  arrives: a spring's tail kept what is below creeping up for 200ms more. */
export const ROW_FOLD = { duration: DURATION.fold, ease: EASE_COLLAPSE };

/** How long a newer step runs before it takes the status line from the one
 *  on it, so a call that returns at once never flashes past. The first step
 *  takes an empty line at once. */
export const STATUS_HOLD_MS = 90;

/** The least a subagent row's step stays on its line before a newer one takes
 *  it, so a run of quick calls reads as steps rather than a flicker. */
export const SUBAGENT_STEP_DWELL_MS = 900;

/** How long a subagent row's step stays once its call returns with nothing
 *  to name after it, so the line does not blank between two steps. */
export const SUBAGENT_STEP_LINGER_MS = 1800;

/** How long a subagent's turn between calls runs before the row says so
 *  ("Thinking"): a burst of calls with quick turns between reads as steps,
 *  and only a turn that lasts is named. */
export const SUBAGENT_BETWEEN_GRACE_MS = 1000;

/** A bot chat's live bubble steadies its step as a subagent row does, but
 *  calmer: it is often the only thing moving on the page, so a step changing
 *  every second reads as busy. A call must run 250ms to be named, a named
 *  step stays at least 1.5s, a thought between calls waits 1s, and a step
 *  with nothing after it stays 1.8s before the bubble says "Working". */
export const BOT_LIVE_STEP_HOLD_MS = 250;
export const BOT_LIVE_STEP_DWELL_MS = 1500;
export const BOT_LIVE_BETWEEN_GRACE_MS = 1000;
export const BOT_LIVE_STEP_LINGER_MS = 1800;

/** How long a bot's live bubble stays away after one of the bot's messages
 *  finishes typing. A turn that has just sent its answer usually ends about a
 *  second later; back sooner, the bubble flashed in and out between the
 *  message and the turn's end. A turn that keeps working is named again once
 *  this passes, while the reader is still on the message. */
export const BOT_LIVE_RETURN_MS = 2000;

/** A bot's message opens its room before its words show: the height unfolds
 *  on the fold spring and the words start fading in this long after the
 *  message mounts, so the first ones are not clipped by the opening box. */
export const BOT_SAY_ROOM_MS = 180;
/** How fast a bot's message fades in, word after word, once its room is open:
 *  the base rate in characters a second, and the deadline by which everything
 *  that arrived is shown. Faster than a reply's typing, since the bubble is
 *  already its final size and nothing moves while the words appear. */
export const BOT_SAY_CPS = 260;
export const BOT_SAY_DRAIN_SECONDS = 1.2;
/** Past this length, or with a table in it, a bot's message fades in whole
 *  rather than word by word: a long reveal keeps the reader waiting on words
 *  already sent, and a table's cells read best all at once. */
export const BOT_SAY_WHOLE_CHARS = 1500;
