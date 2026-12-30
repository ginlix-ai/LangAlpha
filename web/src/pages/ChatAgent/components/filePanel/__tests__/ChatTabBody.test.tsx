import { act, render, screen } from '@testing-library/react';
import { expect, it, vi } from 'vitest';
import { ZERO_USAGE } from '../../../utils/tokenUsage';
import ChatTabBody from '../ChatTabBody';
import { createChatSession } from '../chatSession';
import { createTranscriptStore } from '../transcriptStore';

vi.mock('../../chatView/SubagentTranscript', () => ({ SubagentTranscript: () => <p>Task output</p> }));
vi.mock('../../SubagentStatusBar', () => ({ default: () => null }));

it('restores the scroll position after a temporary gap in replay', ({ onTestFinished }) => {
  const scrollTo = vi.fn();
  // jsdom has no element scrolling. Observe the request on the replacement box.
  const before = Object.getOwnPropertyDescriptor(HTMLElement.prototype, 'scrollTo');
  Object.defineProperty(HTMLElement.prototype, 'scrollTo', { configurable: true, value: scrollTo });
  onTestFinished(() => {
    if (before) Object.defineProperty(HTMLElement.prototype, 'scrollTo', before);
    else Reflect.deleteProperty(HTMLElement.prototype, 'scrollTo');
  });
  const session = createChatSession();
  const tab = { kind: 'chat' as const, id: 'a', chatId: 'task:a', title: 'Review', session };
  const agent = {
    id: tab.chatId, taskId: tab.chatId, name: tab.title, description: tab.title, type: 'research',
    status: 'completed', isActive: false, deferred: false, toolCalls: 0, tokenUsage: ZERO_USAGE, currentTool: '',
    messages: [{ role: 'assistant' }],
  };
  const ready = {
    messages: [], getAgent: () => agent,
    chatActions: { navigation: {}, sendInstruction: vi.fn(), readRuns: vi.fn() },
  };
  const store = createTranscriptStore(ready);
  render(<ChatTabBody transcript={store.reader} tab={tab} />);
  const scroller = screen.getByText('Task output').closest('.overflow-auto')!;
  Object.defineProperties(scroller, {
    clientHeight: { get: () => scroller.isConnected ? 400 : 0 },
    scrollHeight: { get: () => scroller.isConnected ? 2000 : 0 },
  });
  scroller.scrollTop = 350;
  act(() => store.publish({ messages: [], replaying: true }));
  expect(screen.getByRole('status')).toHaveTextContent('Loading');
  expect(session.readPlace()).toBe(350);
  scrollTo.mockClear();
  const empty = { ...agent, messages: [] };
  act(() => store.publish({ ...ready, getAgent: () => empty }));
  expect(scrollTo).not.toHaveBeenCalled();
  act(() => store.publish(ready));
  expect(screen.getByText('Task output')).toBeVisible();
  expect(scrollTo).toHaveBeenCalledWith({ top: 350 });
  act(() => store.publish({ messages: [] }));
  expect(screen.getByRole('status')).toHaveTextContent('Agent not found');
});
