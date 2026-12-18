import { useEffect, useRef, useState } from 'react';
import {
  STATUS_HOLD_MS,
  SUBAGENT_BETWEEN_GRACE_MS,
  SUBAGENT_STEP_DWELL_MS,
  SUBAGENT_STEP_LINGER_MS,
} from '../liveZoneTiming';

/** How long a step waits and stays (see `useSteadyStep`). */
export interface StepTiming {
  hold: number;
  dwell: number;
  betweenGrace: number;
  linger: number;
}

/** A subagent row's. */
export const SUBAGENT_STEP_TIMING: StepTiming = {
  hold: STATUS_HOLD_MS,
  dwell: SUBAGENT_STEP_DWELL_MS,
  betweenGrace: SUBAGENT_BETWEEN_GRACE_MS,
  linger: SUBAGENT_STEP_LINGER_MS,
};

/** A step as the line names it: its text, whether it names what the run
 *  does between calls rather than a call, and the call it names, by its id
 *  and lane, whose progress is drawn under it. */
export interface Step {
  text: string;
  between?: true;
  /** It names no work, only that the run goes on ("Working"): it takes the
   *  line after `linger`, as an empty step would, then holds it as any step
   *  does, so the next step never flashes it away. */
  idle?: true;
  toolCallId?: string;
  agent?: string;
}

function step({ text, between, idle, toolCallId, agent }: Step): Step {
  return {
    text,
    ...(between ? { between } : {}),
    ...(idle ? { idle } : {}),
    ...(toolCallId ? { toolCallId } : {}),
    ...(agent ? { agent } : {}),
  };
}

/**
 * The step a live subagent row names, steadied (and a bot chat's live bubble,
 * with its own `timing`): the run's current call comes and goes as fast as
 * its tools answer, and drawn as is, a quick call flashed past and the line
 * blanked between every two calls.
 *
 * An empty line takes a step at once. A newer step waits until the one shown
 * has had `dwell` and it has itself run `hold`, so a call that returns at
 * once never shows. A step that names what the run does between calls waits
 * `betweenGrace` instead of the hold, so a quick turn between two calls
 * leaves the last call on the line. An empty step leaves the one shown for
 * `linger`. Off (`steady` false:
 * a settled row's result, or a status that says no step) the line follows
 * `step` as given. The call a step names goes with its text, so the progress
 * drawn under the line is always the named call's; a newer call under the
 * same text takes the line at once, as nothing on it changes.
 */
export function useSteadyStep(given: Step, steady: boolean, timing: StepTiming = SUBAGENT_STEP_TIMING): Step {
  const { hold, dwell, betweenGrace, linger } = timing;
  const { text, between, idle, toolCallId, agent } = given;
  const [shown, setShown] = useState<Step>(() => step(given));
  if (shown.text !== text ? !steady || !shown.text : shown.between !== between || shown.idle !== idle || shown.toolCallId !== toolCallId || shown.agent !== agent) {
    setShown(step(given));
  }
  // Never stamped for an idle step there from the start, so it has no dwell
  // left whenever the page loaded.
  const shownAt = useRef(Number.NEGATIVE_INFINITY);
  // Whether the line has shown anything but the idle step it mounted with:
  // read from what is shown, not from how often the effect ran, which
  // StrictMode doubles.
  const [firstText] = useState(shown.text);
  const moved = useRef(false);
  // Declared before the timer's effect, so a step shown in this commit is
  // stamped before the wait of the one after it is measured from it. An idle
  // step there from the start has not stood in for any work, so the first
  // work takes it after the hold alone.
  useEffect(() => {
    if (!shown.idle || shown.text !== firstText) moved.current = true;
    if (moved.current) shownAt.current = performance.now();
  }, [shown.text, shown.idle, firstText]);
  useEffect(() => {
    if (!steady || !shown.text || text === shown.text) return;
    const dwellLeft = dwell - (performance.now() - shownAt.current);
    const wait = !text ? linger : Math.max(idle ? linger : between ? betweenGrace : hold, dwellLeft);
    const timer = setTimeout(() => setShown(step({ text, between, idle, toolCallId, agent })), wait);
    return () => clearTimeout(timer);
  }, [steady, text, between, idle, toolCallId, agent, shown.text, hold, dwell, betweenGrace, linger]);
  return shown;
}
