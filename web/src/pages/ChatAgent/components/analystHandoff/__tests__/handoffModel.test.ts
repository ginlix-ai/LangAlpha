// @vitest-environment node
/**
 * What a hand-off says about itself: the glyph each phase takes in a group's
 * column, and how a proposal, its place and its run's read come together as
 * one row's state.
 */
import { describe, it, expect } from 'vitest';
import type { AnalystProposalState } from '@/types/chat';
import type { DispatchReadStatus, DispatchStatusView } from '../../../hooks/useAnalystDispatchStatus';
import { BOT_PHASE_WORDS } from '../botPhaseWords';
import { columnGlyph, describeHandoff, HANDOFF_PHASES, phaseWords, type HandoffPhase } from '../handoffModel';

describe('columnGlyph', () => {
  it.each<[HandoffPhase, string]>([
    ['starting', 'pending'],
    ['working', 'live'],
    ['needs_input', 'ring'],
    ['failed', 'alert'],
    ['stopped', 'stop'],
    ['not_started', 'alert'],
  ])('gives a %s run the glyph it has beside its words, %s', (phase, glyph) => {
    expect(HANDOFF_PHASES[phase].glyph).toBe(glyph);
    expect(columnGlyph(phase)).toBe(glyph);
  });

  it('fills the place of a finished run, which has none beside its words, with done', () => {
    expect(HANDOFF_PHASES.finished.glyph).toBeNull();
    expect(columnGlyph('finished')).toBe('done');
  });

  it('leaves no phase without a glyph', () => {
    for (const phase of Object.keys(HANDOFF_PHASES) as HandoffPhase[]) {
      expect(columnGlyph(phase)).toBeTruthy();
    }
  });
});

describe('phaseWords with the bot keys', () => {
  const t = ((key: string) => key) as never;
  it.each<[HandoffPhase, string, string]>([
    ['starting', 'bots:deliverables.thread.starting', 'bots:deliverables.thread.starting'],
    ['working', 'bots:deliverables.thread.working', 'bots:deliverables.thread.working'],
    ['needs_input', 'bots:deliverables.thread.needsAnswer', 'bots:deliverables.thread.needsAnswer'],
    ['finished', 'bots:deliverables.thread.done', 'bots:deliverables.thread.doneIn'],
    ['failed', 'bots:deliverables.thread.couldntFinish', 'bots:deliverables.thread.couldntFinish'],
    ['stopped', 'bots:deliverables.thread.stopped', 'bots:deliverables.thread.stoppedAfter'],
    ['not_started', 'bots:deliverables.thread.couldntStart', 'bots:deliverables.thread.couldntStart'],
  ])('words %s with its bot key, and its duration key where it has one', (phase, plain, timed) => {
    expect(phaseWords(phase, undefined, undefined, t, BOT_PHASE_WORDS)).toBe(plain);
    expect(phaseWords(phase, 1000, 66000, t, BOT_PHASE_WORDS)).toBe(timed);
  });
});

describe('describeHandoff', () => {
  const PROPOSAL: AnalystProposalState = {
    status: 'approved',
    question: 'Is NVDA overvalued vs AMD?',
    workspace_name: 'Semis',
    thread_id: 'th-1',
    interruptId: 'i-1',
  };
  const read = (status: DispatchReadStatus): DispatchStatusView => ({ status, read: true });

  describe('steered', () => {
    it('is set for a hand-off sent into a run of the analyst\'s already going', () => {
      expect(describeHandoff({ ...PROPOSAL, steer_id: 'steer-1', run_id: 'run-1' }, {}, read('running')).steered).toBe(true);
    });

    it('is not set for a steer no run ever took in, which was sent into nothing', () => {
      expect(describeHandoff({ ...PROPOSAL, steer_id: 'steer-1', run_id: 'run-1' }, {}, read('dropped')).steered).toBe(false);
    });

    it('is not set for one that started a run of its own', () => {
      expect(describeHandoff({ ...PROPOSAL, run_id: 'run-1' }, {}, read('running')).steered).toBe(false);
      expect(describeHandoff(PROPOSAL, {}, read('running')).steered).toBe(false);
    });
  });

  describe('reportId', () => {
    it.each<[DispatchReadStatus, HandoffPhase]>([
      ['starting', 'starting'],
      ['running', 'working'],
      ['needs_input', 'needs_input'],
    ])('is left out while the run still moves (%s), though the place has one', (status, phase) => {
      const state = describeHandoff(PROPOSAL, { reportId: 'msg-report' }, read(status));
      expect(state.phase).toBe(phase);
      expect(state.reportId).toBeUndefined();
    });

    it.each<[DispatchReadStatus, HandoffPhase]>([
      ['completed', 'finished'],
      ['failed', 'failed'],
      ['stopped', 'stopped'],
    ])('answers a run that ended, however it ended (%s)', (status, phase) => {
      const state = describeHandoff(PROPOSAL, { reportId: 'msg-report' }, read(status));
      expect(state.phase).toBe(phase);
      expect(state.reportId).toBe('msg-report');
    });

    it('is absent for a run that ended with no report in the conversation yet', () => {
      expect(describeHandoff(PROPOSAL, {}, read('completed')).reportId).toBeUndefined();
    });
  });

  it('reads a completed run as finished whether or not its report is in', () => {
    expect(describeHandoff(PROPOSAL, {}, read('completed')).phase).toBe('finished');
    expect(describeHandoff(PROPOSAL, { reportId: 'msg-report' }, read('completed')).phase).toBe('finished');
  });
});
