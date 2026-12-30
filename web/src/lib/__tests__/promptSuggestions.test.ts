import { renderHook, act } from '@testing-library/react';
import { beforeEach, describe, expect, it } from 'vitest';
import { runAuthResets } from '@/lib/authResets';
import { applyFeedEvent, publishLocalRunning, publishLocalSettled } from '@/lib/threadLifecycle/store';
import { dismissPromptSuggestion, takePromptSuggestion, usePromptSuggestion } from '../promptSuggestions';

const shown = (threadId = 't-1') => renderHook(() => usePromptSuggestion(threadId)).result;
const settle = (runId: string, runSeq: number) =>
  applyFeedEvent({ type: 'run_settled', thread_id: 't-1', run_id: runId, run_seq: runSeq, status: 'completed' });

describe('promptSuggestions', () => {
  beforeEach(() => {
    runAuthResets();
    localStorage.clear();
  });

  it('offers the suggestion of the latest run, on its own thread', () => {
    const mine = shown();
    const other = shown('t-2');
    act(() => { settle('run-1', 1); takePromptSuggestion('t-1', { run_id: 'run-1', text: 'Plot both.' }); });
    expect(mine.current).toBe('Plot both.');
    expect(other.current).toBeNull();
  });

  it('drops it once a newer run starts, here or elsewhere, and for good', () => {
    const mine = shown();
    act(() => { settle('run-1', 1); takePromptSuggestion('t-1', { run_id: 'run-1', text: 'Plot both.' }); });
    act(() => publishLocalRunning('t-1', 'run-2'));
    expect(mine.current).toBeNull();
    act(() => settle('run-2', 2));
    expect(mine.current).toBeNull();
  });

  it('stays gone when this tab ends the newer run before the feed names it', () => {
    const mine = shown();
    act(() => { settle('run-1', 1); takePromptSuggestion('t-1', { run_id: 'run-1', text: 'Plot both.' }); });
    act(() => publishLocalRunning('t-1')); // the send, before the server names its run
    act(() => publishLocalRunning('t-1', 'run-2'));
    act(() => publishLocalSettled('t-1', 'run-2'));
    expect(mine.current).toBeNull();
  });

  it('takes none from a status that answers while a newer send has no run yet', () => {
    const mine = shown();
    act(() => settle('run-1', 1));
    act(() => publishLocalRunning('t-1'));
    act(() => takePromptSuggestion('t-1', { run_id: 'run-1', text: 'Plot both.' }, Date.now()));
    act(() => publishLocalRunning('t-1', 'run-2'));
    act(() => publishLocalSettled('t-1', 'run-2'));
    expect(mine.current).toBeNull();
  });

  it('keeps one for a run the feed, still behind, has not heard of', () => {
    const mine = shown();
    act(() => applyFeedEvent({ type: 'run_started', thread_id: 't-1', run_id: 'run-1', run_seq: 1, status: 'running' }));
    act(() => takePromptSuggestion('t-1', { run_id: 'run-2', text: 'Export it.' }, Date.now()));
    act(() => settle('run-2', 2));
    expect(mine.current).toBe('Export it.');
  });

  it('keeps one that came while an older status was out', () => {
    const mine = shown();
    const asked = Date.now() - 1000;
    act(() => takePromptSuggestion('t-1', { run_id: 'run-2', text: 'Export it.' }));
    act(() => takePromptSuggestion('t-1', { run_id: 'run-1', text: 'Plot both.' }, asked));
    expect(mine.current).toBe('Export it.');
  });

  it('offers what a status read brings before any run is known', () => {
    const mine = shown();
    act(() => takePromptSuggestion('t-1', { run_id: 'run-1', text: 'Plot both.' }));
    expect(mine.current).toBe('Plot both.');
  });

  it('stays dismissed when the status brings it again, and offers the next run', () => {
    const mine = shown();
    act(() => takePromptSuggestion('t-1', { run_id: 'run-1', text: 'Plot both.' }));
    act(() => dismissPromptSuggestion('t-1'));
    act(() => takePromptSuggestion('t-1', { run_id: 'run-1', text: 'Plot both.' }));
    expect(mine.current).toBeNull();
    act(() => takePromptSuggestion('t-1', { run_id: 'run-2', text: 'Export it.' }));
    expect(mine.current).toBe('Export it.');
  });

  it('drops one taken before a status read that names none, and keeps one that came while it was out', () => {
    const mine = shown();
    act(() => takePromptSuggestion('t-1', { run_id: 'run-1', text: 'Plot both.' }));
    const before = Date.now() - 1000;
    act(() => takePromptSuggestion('t-1', null, before));
    expect(mine.current).toBe('Plot both.');
    act(() => takePromptSuggestion('t-1', undefined, Date.now() + 1000)); // a server that never says
    expect(mine.current).toBe('Plot both.');
    act(() => takePromptSuggestion('t-1', null, Date.now() + 1000));
    expect(mine.current).toBeNull();
  });

  it('takes nothing malformed', () => {
    const mine = shown();
    act(() => { [null, undefined, {}, { run_id: 'r' }, { run_id: 'r', text: '' }].forEach((raw) => takePromptSuggestion('t-1', raw)); });
    expect(mine.current).toBeNull();
  });
});
