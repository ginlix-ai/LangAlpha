import { useEffect, useRef, useState } from 'react';
import {
  STATUS_HOLD_MS,
  SUBAGENT_BETWEEN_GRACE_MS,
  SUBAGENT_STEP_DWELL_MS,
  SUBAGENT_STEP_LINGER_MS,
} from '../liveZoneTiming';

/** A step as the line names it: its text, whether it names what the run
 *  does between calls rather than a call, and the call it names, by its id
 *  and lane, whose progress is drawn under it. */
export interface Step {
  text: string;
  between?: true;
  toolCallId?: string;
  agent?: string;
}

function step({ text, between, toolCallId, agent }: Step): Step {
  return {
    text,
    ...(between ? { between } : {}),
    ...(toolCallId ? { toolCallId } : {}),
    ...(agent ? { agent } : {}),
  };
}

/**
 * The step a live subagent row names, steadied: the run's current call comes
 * and goes as fast as its tools answer, and drawn as is, a quick call flashed
 * past and the line blanked between every two calls.
 *
 * An empty line takes a step at once. A newer step waits until the one shown
 * has had SUBAGENT_STEP_DWELL_MS and it has itself run STATUS_HOLD_MS, so a
 * call that returns at once never shows. A step that names what the run does
 * between calls waits SUBAGENT_BETWEEN_GRACE_MS instead of the hold, so a
 * quick turn between two calls leaves the last call on the line. An empty
 * step leaves the one shown for SUBAGENT_STEP_LINGER_MS. Off (`steady` false:
 * a settled row's result, or a status that says no step) the line follows
 * `step` as given. The call a step names goes with its text, so the progress
 * drawn under the line is always the named call's; a newer call under the
 * same text takes the line at once, as nothing on it changes.
 */
export function useSteadyStep(given: Step, steady: boolean): Step {
  const { text, between, toolCallId, agent } = given;
  const [shown, setShown] = useState<Step>(() => step(given));
  if (shown.text !== text ? !steady || !shown.text : shown.between !== between || shown.toolCallId !== toolCallId || shown.agent !== agent) {
    setShown(step(given));
  }
  const shownAt = useRef(0);
  // Declared before the timer's effect, so a step shown in this commit is
  // stamped before the wait of the one after it is measured from it.
  useEffect(() => {
    shownAt.current = performance.now();
  }, [shown.text]);
  useEffect(() => {
    if (!steady || !shown.text || text === shown.text) return;
    const dwellLeft = SUBAGENT_STEP_DWELL_MS - (performance.now() - shownAt.current);
    const wait = !text
      ? SUBAGENT_STEP_LINGER_MS
      : Math.max(between ? SUBAGENT_BETWEEN_GRACE_MS : STATUS_HOLD_MS, dwellLeft);
    const timer = setTimeout(() => setShown(step({ text, between, toolCallId, agent })), wait);
    return () => clearTimeout(timer);
  }, [steady, text, between, toolCallId, agent, shown.text]);
  return shown;
}
