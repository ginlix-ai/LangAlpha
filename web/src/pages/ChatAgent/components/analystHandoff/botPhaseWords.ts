import type { HandoffPhase, PhaseWordKeys } from './handoffModel';

/** A bot's chat words the phases in its own copy. Apart from the model, so
 *  the bots copy loads only with what a bot's chat draws (`BotHandoff`). */
export const BOT_PHASE_WORDS: Readonly<Record<HandoffPhase, PhaseWordKeys>> = {
  starting: { labelKey: 'bots:deliverables.thread.starting' },
  working: { labelKey: 'bots:deliverables.thread.working' },
  needs_input: { labelKey: 'bots:deliverables.thread.needsAnswer' },
  finished: { labelKey: 'bots:deliverables.thread.done', afterKey: 'bots:deliverables.thread.doneIn' },
  failed: { labelKey: 'bots:deliverables.thread.couldntFinish' },
  stopped: { labelKey: 'bots:deliverables.thread.stopped', afterKey: 'bots:deliverables.thread.stoppedAfter' },
  not_started: { labelKey: 'bots:deliverables.thread.couldntStart' },
};
