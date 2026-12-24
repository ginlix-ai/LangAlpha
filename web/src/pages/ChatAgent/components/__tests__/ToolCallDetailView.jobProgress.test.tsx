/**
 * A command call's detail draws the live progress of its own lane's job.
 * Call ids repeat across lanes, so the main transcript's call and a
 * subagent's call of the same id are two calls: the detail of one never
 * draws the other's job.
 */
import React from 'react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { renderWithProviders } from '@/test/utils';
import { applyLiveProgress, resetJobProgress } from '@/lib/jobProgress/store';
import { ThreadCommandsContext } from '../commands/threadCommandsContext';
import { findInTranscripts } from '../chatView/toolCallLookup';

vi.mock('react-i18next', () => ({
  useTranslation: () => ({ t: (key: string) => key, i18n: { language: 'en' } }),
}));
vi.mock('@/hooks/useIsMobile', () => ({ useIsMobile: () => true }));
vi.mock('@/contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'dark' }) }));

import ToolCallDetailView, { type ToolCallProcessRecord } from '../ToolCallDetailView';

const CALL = 'functions.Bash:0';
const bash: ToolCallProcessRecord = {
  toolName: 'Bash',
  toolCall: { id: CALL, name: 'Bash', args: { command: 'python train.py' } },
  toolCallResult: { content: 'ok' },
  isComplete: true,
};
const turn = (proc: ToolCallProcessRecord) => [{ id: 'm1', toolCallProcesses: { [CALL]: proc } }];

const drawn = (proc: ToolCallProcessRecord) => renderWithProviders(
  <ThreadCommandsContext value="t1"><ToolCallDetailView toolCallProcess={proc} /></ThreadCommandsContext>,
).container.querySelector('[data-job-progress]')?.textContent ?? '';

afterEach(() => resetJobProgress());

describe("a command call's detail", () => {
  it("draws none for a main call with no job, never a subagent's job of the same id", () => {
    applyLiveProgress({ commandId: 'bg-sub', threadId: 't1', agent: 'task:abc', toolCallId: CALL }, [{ kind: 'progress', id: '', label: 'Sub' }], 1);
    const main = findInTranscripts(turn(bash), [], CALL)!;
    expect(drawn(main)).toBe('');
  });

  it("draws the job of the lane whose transcript holds the call", () => {
    applyLiveProgress({ commandId: 'bg-main', threadId: 't1', agent: 'main', toolCallId: CALL }, [{ kind: 'progress', id: '', label: 'Main' }], 1);
    applyLiveProgress({ commandId: 'bg-sub', threadId: 't1', agent: 'task:abc', toolCallId: CALL }, [{ kind: 'progress', id: '', label: 'Sub' }], 1);
    const sub = { ...bash, toolCallResult: { content: 'sub' } };
    const fromSub = findInTranscripts([], [{ agent: 'task:abc', messages: turn(sub) }], CALL, 'task:abc')!;
    expect(fromSub._agent).toBe('task:abc');
    // The same record read again is the same copy, so a reader comparing reads sees no change.
    expect(findInTranscripts([], [{ agent: 'task:abc', messages: turn(sub) }], CALL, 'task:abc')).toBe(fromSub);
    expect(drawn(fromSub)).toContain('Sub');
    expect(drawn(findInTranscripts(turn(bash), [{ agent: 'task:abc', messages: turn(sub) }], CALL)!)).toContain('Main');
  });
});
